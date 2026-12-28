package firehose

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/lifecycle"
	"github.com/lyeith/eventbus/internal/s3delivery"
)

const maxRecordBytes = 1000 * 1024
const maxBatchBytes = 4 * 1024 * 1024
const maxBufferedBytes = 64 * 1024 * 1024

var (
	errStreamNotFound = errors.New("stream not found")
	errStreamDeleting = errors.New("stream is being deleted")
)

type bufferedRecord struct {
	source        []byte
	data          []byte
	originalBytes int
	arrived       time.Time
	group         string
	keys          map[string]string
	errorType     string
	lease         *devactivity.Lease
}
type deliveryObject struct {
	key           string
	data          []byte
	records       []bufferedRecord
	originalBytes int
	attempts      int
	firstFailure  time.Time
	retryAt       time.Time
	retryFailures int
	lastError     string
	failureCode   string
}

type DeliveryStream struct {
	// Legacy direct-store identifiers/configuration are immutable after creation.
	Name, ARN, BucketName, Prefix, ErrorPrefix, Status string
	BufferSizeMB                                       int
	BufferInterval                                     time.Duration
	config                                             StreamConfig
	location                                           *time.Location // immutable, shared by grouping and object preparation
	metadata                                           RecordMetadataExtractor
	buildObject                                        objectBuilder
	created                                            time.Time
	buffer                                             []bufferedRecord
	pending                                            []*deliveryObject
	bufferedBytes                                      int
	// retainedRecords counts accepted buffer and pending records, including
	// preparation/retry intervals; only joined successful delivery decrements it.
	retainedRecords   int
	lastDeliveryError string
	diagnostics       deliveryDiagnostics
	mu                sync.Mutex
	flushSlot         chan struct{}
	stopping          bool
	cancel            context.CancelFunc
	flush             chan struct{}
	done              chan struct{}
}

type StreamSnapshot struct {
	Name, ARN, Status                              string
	Config                                         StreamConfig
	CreatedAt                                      time.Time
	BufferedRecords, BufferedBytes, PendingObjects int
	LastDeliveryError                              string
}

type FirehoseManager struct {
	streams           map[string]*DeliveryStream
	mu                sync.RWMutex
	region, accountID string
	s3                s3delivery.Target
	metadata          MetadataExtractor
	buildObject       objectBuilder
	dev               *devDelivery
	bufferLimit       int
	now               func() time.Time
	logDelivery       func(deliveryLogEvent)
	httpClient        *http.Client
	shutdown          *lifecycle.Completion // non-nil once admission stops
}

// NewFirehoseManager preserves the static-credential construction contract.
// Callers requiring a session token use NewFirehoseManagerWithS3Credentials.
func NewFirehoseManager(region, accountID, s3Endpoint, s3AccessKey, s3SecretKey string) *FirehoseManager {
	return NewFirehoseManagerWithS3Credentials(region, accountID, s3Endpoint, S3Credentials{AccessKeyID: s3AccessKey, SecretAccessKey: s3SecretKey})
}

// NewFirehoseManagerWithS3Credentials fixes delivery credentials for this manager.
// Credential defaults and selection belong to the caller; no environment or AWS
// provider chain is consulted.
func NewFirehoseManagerWithS3Credentials(region, accountID, s3Endpoint string, credentials S3Credentials) *FirehoseManager {
	if region == "" {
		region = "us-east-1"
	}
	if accountID == "" {
		accountID = "000000000000"
	}
	return &FirehoseManager{
		streams:     make(map[string]*DeliveryStream),
		region:      region,
		accountID:   accountID,
		s3:          s3delivery.NewTarget(s3Endpoint, region, credentials),
		bufferLimit: maxBufferedBytes,
		now:         time.Now,
		logDelivery: writeDeliveryLog,
		buildObject: makeObject,
		httpClient:  s3delivery.NewHTTPClient(nil),
	}
}

// SetMetadataExtractor is a construction-time port, never a mutable per-request
// override of a stream's accepted native processor settings.
func (fm *FirehoseManager) SetMetadataExtractor(extractor MetadataExtractor) error {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if fm.shutdown != nil || len(fm.streams) != 0 {
		return errors.New("metadata runtime must be configured before stream creation")
	}
	fm.metadata = extractor
	return nil
}

// CreateStream preserves the existing embedded-host provisioning entry point,
// including accelerated intervals. Native HTTP creation uses validated config.
func (fm *FirehoseManager) CreateStream(name, bucketName, prefix, errorPrefix string, bufferSizeMB, bufferIntervalSec int) (*DeliveryStream, error) {
	if bufferSizeMB <= 0 {
		bufferSizeMB = 1
	}
	if bufferIntervalSec <= 0 {
		bufferIntervalSec = 60
	}
	config := StreamConfig{Name: name, BucketARN: "arn:aws:s3:::" + bucketName, Prefix: prefix, ErrorOutputPrefix: errorPrefix, CompressionFormat: "UNCOMPRESSED", CustomTimeZone: "UTC", BufferingHints: BufferingHints{SizeInMBs: bufferSizeMB, IntervalInSeconds: bufferIntervalSec}}
	return fm.createStream(config, nil, time.UTC)
}

func (fm *FirehoseManager) CreateConfiguredStream(ctx context.Context, config StreamConfig) (*DeliveryStream, error) {
	fm.mu.RLock()
	extractor := fm.metadata
	fm.mu.RUnlock()
	config = cloneConfig(config)
	location, err := validateConfig(config, extractor)
	if err != nil {
		return nil, err
	}
	processor, err := prepareMetadataExtractor(ctx, extractor, config.metadataQuery())
	if err != nil {
		return nil, fmt.Errorf("invalid MetadataExtractionQuery: %w", err)
	}
	return fm.createStream(config, processor, location)
}

func (fm *FirehoseManager) createStream(config StreamConfig, metadata RecordMetadataExtractor, location *time.Location) (*DeliveryStream, error) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if fm.shutdown != nil {
		return nil, errors.New("firehose is stopping")
	}
	if existing := fm.streams[config.Name]; existing != nil {
		// DeleteStream sets stopping under both the registry and stream locks.
		// A failed final flush reserves the name until a successful delete.
		if existing.stopping {
			return nil, errStreamDeleting
		}
		if !reflect.DeepEqual(existing.config, config) {
			return nil, errors.New("stream already exists with different configuration")
		}
		return existing, nil
	}
	config = cloneConfig(config)
	ctx, cancel := context.WithCancel(context.Background())
	_, bucket, _ := strings.Cut(config.BucketARN, ":::")
	ds := &DeliveryStream{Name: config.Name, ARN: fmt.Sprintf("arn:aws:firehose:%s:%s:deliverystream/%s", fm.region, fm.accountID, config.Name), BucketName: bucket, Prefix: config.Prefix, ErrorPrefix: config.ErrorOutputPrefix, BufferSizeMB: config.BufferingHints.SizeInMBs, BufferInterval: time.Duration(config.BufferingHints.IntervalInSeconds) * time.Second, Status: "ACTIVE", config: config, location: location, metadata: metadata, buildObject: fm.buildObject, created: time.Now(), cancel: cancel, flush: make(chan struct{}, 1), flushSlot: make(chan struct{}, 1), done: make(chan struct{})}
	fm.streams[ds.Name] = ds
	go fm.flushLoop(ctx, ds)
	return ds, nil
}

func (fm *FirehoseManager) GetStream(name string) *DeliveryStream {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return fm.streams[name]
}

func (fm *FirehoseManager) Snapshot(name string) (StreamSnapshot, bool) {
	fm.mu.RLock()
	ds := fm.streams[name]
	fm.mu.RUnlock()
	if ds == nil {
		return StreamSnapshot{}, false
	}
	ds.mu.Lock()
	defer ds.mu.Unlock()
	status := ds.Status
	if ds.stopping {
		status = "DELETING"
	}
	return StreamSnapshot{Name: ds.Name, ARN: ds.ARN, Status: status, Config: cloneConfig(ds.config), CreatedAt: ds.created, BufferedRecords: ds.retainedRecords, BufferedBytes: ds.bufferedBytes, PendingObjects: len(ds.pending), LastDeliveryError: ds.lastDeliveryError}, true
}

// PutFirehoseRecord satisfies the consumer-owned SNS delivery port without a
// dependency on messaging. Only this manager's region/account/stream is valid.
func (fm *FirehoseManager) PutFirehoseRecord(ctx context.Context, arn string, data []byte) (string, error) {
	prefix := fmt.Sprintf("arn:aws:firehose:%s:%s:deliverystream/", fm.region, fm.accountID)
	if !strings.HasPrefix(arn, prefix) || !streamNameRE.MatchString(strings.TrimPrefix(arn, prefix)) {
		return "", errors.New("Firehose endpoint must identify a local stream in this region and account")
	}
	ds := fm.GetStream(strings.TrimPrefix(arn, prefix))
	if ds == nil || ds.ARN != arn {
		return "", errors.New("Firehose stream does not exist")
	}
	results, err := fm.AcceptRecordBatch(ctx, ds, [][]byte{data})
	if err != nil {
		return "", err
	}
	if results[0].ErrorCode != "" {
		return "", errors.New(results[0].ErrorMessage)
	}
	return results[0].RecordID, nil
}

type RecordResult struct{ RecordID, ErrorCode, ErrorMessage string }

func validateRecords(records [][]byte) error {
	if len(records) < 1 || len(records) > 500 {
		return errors.New("Records must contain 1..500 records")
	}
	total := 0
	for _, record := range records {
		if len(record) > maxRecordBytes {
			return errors.New("Record.Data exceeds 1000 KiB")
		}
		total += len(record)
	}
	if total > maxBatchBytes {
		return errors.New("Records exceed 4 MiB")
	}
	return nil
}

func processingFailure(data []byte, arrived time.Time, code string, attempts int) []byte {
	message := "Unable to extract partition keys or evaluate the configured prefix"
	if strings.Contains(code, "DeliveryFailed") {
		message = "Destination delivery retry window was exhausted"
	}
	encoded, _ := json.Marshal(map[string]interface{}{"attemptsMade": attempts, "arrivalTimestamp": arrived.UnixMilli(), "errorCode": code, "errorMessage": message, "lastErrorTimestamp": time.Now().UnixMilli(), "rawData": base64.StdEncoding.EncodeToString(data)})
	return append(encoded, '\n')
}

func prepareRecord(ctx context.Context, config StreamConfig, location *time.Location, extractor RecordMetadataExtractor, data []byte, arrived time.Time) bufferedRecord {
	record := bufferedRecord{data: bytes.Clone(data), originalBytes: len(data), arrived: arrived}
	record.source = record.data
	if query := config.metadataQuery(); query != "" {
		keys, err := extractor.Extract(ctx, data)
		if err == nil {
			record.keys = make(map[string]string)
			for key, value := range keys {
				if strings.Contains(config.Prefix, "!{partitionKeyFromQuery:"+key+"}") {
					record.keys[key] = value
				}
			}
			_, err = renderPrefix(config.Prefix, arrived.In(location), keys, "", false, true, false)
		}
		if err != nil {
			record.errorType = "dynamic-partitioning-failed"
			record.data = processingFailure(data, arrived, "DynamicPartitioning.MetadataExtractionFailed", 1)
		}
	}
	prefix := config.Prefix
	if record.errorType != "" {
		prefix = config.ErrorOutputPrefix
	}
	// Random prefixes are object-level decisions, not partition identities.
	groupingPrefix := strings.ReplaceAll(prefix, "!{firehose:random-string}", "__random__")
	record.group, _ = renderPrefix(groupingPrefix, arrived.In(location), record.keys, record.errorType, record.errorType != "", config.DynamicPartitioningConfiguration.Enabled, false)
	if config.appendDelimiter() && record.errorType == "" {
		record.data = append(record.data, '\n')
	}
	return record
}

func (fm *FirehoseManager) AcceptRecordBatch(ctx context.Context, ds *DeliveryStream, records [][]byte) ([]RecordResult, error) {
	// Bound a whole batch, including repeated expensive record-dependent queries.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := validateRecords(records); err != nil {
		return nil, err
	}
	fm.mu.RLock()
	valid := fm.shutdown == nil && ds != nil && fm.streams[ds.Name] == ds
	fm.mu.RUnlock()
	if !valid {
		return nil, errors.New("firehose stream is unavailable")
	}
	prepared := make([]bufferedRecord, len(records))
	arrived := time.Now()
	for index, data := range records {
		prepared[index] = prepareRecord(ctx, ds.config, ds.location, ds.metadata, data, arrived)
	}
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	if fm.shutdown != nil || fm.streams[ds.Name] != ds {
		return nil, errors.New("firehose stream is unavailable")
	}
	ds.mu.Lock()
	defer ds.mu.Unlock()
	results := make([]RecordResult, len(records))
	for index, record := range prepared {
		if ds.stopping || ctx.Err() != nil || ds.retainedRecords >= 100000 || ds.bufferedBytes+record.originalBytes > fm.bufferLimit {
			results[index] = RecordResult{ErrorCode: "ServiceUnavailableException", ErrorMessage: "Firehose stream is stopping or its retained delivery buffer is full"}
			continue
		}
		recordID := uuid.NewString()
		if fm.dev != nil {
			lease, err := fm.dev.beginRecord(recordID)
			if err != nil {
				results[index] = RecordResult{ErrorCode: "ServiceUnavailableException", ErrorMessage: "Firehose delivery ownership is unavailable"}
				continue
			}
			record.lease = lease
		}
		ds.buffer = append(ds.buffer, record)
		ds.bufferedBytes += record.originalBytes
		ds.retainedRecords++
		results[index].RecordID = recordID
	}
	select {
	case ds.flush <- struct{}{}:
	default:
	}
	fm.devWake()
	return results, nil
}

func (fm *FirehoseManager) PutRecord(ds *DeliveryStream, data []byte) (string, error) {
	ids, err := fm.PutRecordBatch(ds, [][]byte{data})
	if err != nil {
		return "", err
	}
	return ids[0], nil
}
func (fm *FirehoseManager) PutRecordBatch(ds *DeliveryStream, records [][]byte) ([]string, error) {
	results, err := fm.AcceptRecordBatch(context.Background(), ds, records)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(results))
	var failures []error
	for index, result := range results {
		ids[index] = result.RecordID
		if result.ErrorCode != "" {
			failures = append(failures, errors.New(result.ErrorMessage))
		}
	}
	return ids, errors.Join(failures...)
}

func (fm *FirehoseManager) flushLoop(ctx context.Context, ds *DeliveryStream) {
	defer close(ds.done)
	tick := min(time.Duration(ds.config.BufferingHints.IntervalInSeconds)*time.Second, time.Second)
	if tick <= 0 {
		tick = time.Second
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-ds.flush:
		}
		if ctx.Err() != nil {
			return
		}
		_ = fm.flush(ctx, ds, flushScheduled)
	}
}

func (fm *FirehoseManager) flushBuffer(ctx context.Context, ds *DeliveryStream) error {
	// Explicit final/manual flushing attempts each pending object once, even if
	// its normal retry is delayed. The result must still report retained failure.
	return fm.flush(ctx, ds, flushFinal)
}

// Scheduled delivery observes both thresholds and backoff. Retained drains
// ignore thresholds. Only an explicit final flush bypasses retry delays.
type flushMode uint8

const (
	flushScheduled flushMode = iota
	flushDrain
	flushFinal
)

func (fm *FirehoseManager) flush(ctx context.Context, ds *DeliveryStream, mode flushMode) (resultErr error) {
	ctx, finishAttempt, err := fm.devAttempt(ctx)
	if err != nil {
		return err
	}
	attempted := 0
	var acknowledged []*devactivity.Lease
	acquired := false
	defer finishAttempt()
	defer func() {
		if acquired {
			<-ds.flushSlot
		}
		// Completions cannot reenter a stream/entity lock or report safe ownership
		// until the serialized attempt and response-body cleanup have joined.
		if err := finishDeliveredLeases(acknowledged, mode); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	defer func() {
		if acquired && ctx.Err() == nil {
			fm.reportDelivery(ds, attempted, resultErr)
		}
	}()
	select {
	case ds.flushSlot <- struct{}{}:
		acquired = true
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ds.mu.Lock()
	if owner, ok := ctx.Value(devForceContextKey{}).(*devDelivery); ok {
		owner.mu.Lock()
		forcing := owner.forcing && owner.abort == nil
		owner.mu.Unlock()
		if !forcing {
			ds.mu.Unlock()
			return nil
		}
	}
	// Accepted records remain in the quota-counted buffer while the serialized
	// flush owns an immutable snapshot. Appends can proceed during construction.
	buffer := append([]bufferedRecord(nil), ds.buffer...)
	ds.mu.Unlock()
	objects, selected, err := buildBufferedObjects(ctx, ds, buffer, mode != flushScheduled)
	if err != nil {
		return err
	}
	ds.mu.Lock()
	if err := ctx.Err(); err != nil {
		ds.mu.Unlock()
		return err
	}
	ds.pending = append(ds.pending, objects...)
	commitBufferedObjects(ds, len(buffer), selected)
	pending := append([]*deliveryObject(nil), ds.pending...)
	ds.mu.Unlock()
	var failures []error
	for _, object := range pending {
		// Dynamic partition retry duration is a delivery window. Once exhausted,
		// records move to the configured error prefix; that object itself stays
		// retained/retryable while the destination remains unavailable.
		ds.mu.Lock()
		retrySeconds := 300
		if options := ds.config.DynamicPartitioningConfiguration.RetryOptions; options != nil {
			retrySeconds = options.DurationInSeconds
		}
		if ds.config.DynamicPartitioningConfiguration.Enabled && !object.firstFailure.IsZero() && object.records[0].errorType == "" && !fm.now().Before(object.firstFailure.Add(time.Duration(retrySeconds)*time.Second)) {
			// The flush slot exclusively owns replacement; readers see its old
			// immutable records until the complete replacement is published.
			records, attempts := object.records, object.attempts
			ds.mu.Unlock()
			failed := make([]bufferedRecord, len(records))
			for index, record := range records {
				if err := ctx.Err(); err != nil {
					return err
				}
				record.errorType = "dynamic-partitioning-failed"
				record.data = processingFailure(record.source, record.arrived, "DynamicPartitioning.DeliveryFailed", attempts)
				failed[index] = record
			}
			replacement, prepareErr := ds.buildObject(ctx, ds.config, ds.location, failed)
			if prepareErr != nil {
				return prepareErr
			}
			ds.mu.Lock()
			if err := ctx.Err(); err != nil {
				ds.mu.Unlock()
				return err
			}
			object.key, object.data, object.records = replacement.key, replacement.data, replacement.records
			// This is a new error destination, admitted immediately at the
			// native retry-window boundary, with its own bounded retry delay.
			object.retryAt = time.Time{}
			object.retryFailures = 0
		}
		if mode != flushFinal && !object.retryAt.IsZero() && fm.now().Before(object.retryAt) {
			ds.mu.Unlock()
			continue
		}
		ds.mu.Unlock()
		_, bucket, _ := strings.Cut(ds.config.BucketARN, ":::")
		err := fm.putS3Object(ctx, bucket, object.key, object.data)
		attempted++
		ds.mu.Lock()
		object.attempts++
		if err == nil {
			for _, record := range object.records {
				if record.lease != nil {
					acknowledged = append(acknowledged, record.lease)
				}
			}
			for index, current := range ds.pending {
				if current == object {
					ds.pending = slices.Delete(ds.pending, index, index+1)
					break
				}
			}
			ds.bufferedBytes -= object.originalBytes
			ds.retainedRecords -= len(object.records)
			refreshLastDeliveryError(ds)
		} else {
			if object.firstFailure.IsZero() {
				object.firstFailure = fm.now()
			}
			object.retryFailures++
			object.retryAt = fm.now().Add(deliveryRetryDelay(object.retryFailures))
			object.lastError = err.Error()
			object.failureCode = deliveryFailureCode(err)
			ds.lastDeliveryError = object.lastError
			failures = append(failures, fmt.Errorf("Firehose retained %d records after failed delivery: %w", len(object.records), err))
		}
		ds.mu.Unlock()
	}
	return errors.Join(failures...)
}

func (fm *FirehoseManager) putS3Object(ctx context.Context, bucket, key string, data []byte) error {
	if err := fm.s3.PutObject(ctx, fm.httpClient, bucket, key, "application/octet-stream", data); err != nil {
		return fmt.Errorf("Firehose %w", err)
	}
	return nil
}

// DeleteStream selects and fences the stream in one registry operation.
// A concurrent delete may finish first and free the name for another stream.
func (fm *FirehoseManager) DeleteStream(ctx context.Context, name string) error {
	fm.mu.Lock()
	ds := fm.streams[name]
	if ds == nil {
		fm.mu.Unlock()
		return errStreamNotFound
	}
	if fm.shutdown != nil {
		fm.mu.Unlock()
		return errors.New("firehose is stopping")
	}
	ds.mu.Lock()
	ds.stopping = true
	ds.mu.Unlock()
	fm.mu.Unlock()
	ds.cancel()
	if err := fm.finishStream(ctx, ds); err != nil {
		return err
	}
	fm.mu.Lock()
	if fm.streams[name] == ds {
		delete(fm.streams, name)
	}
	fm.mu.Unlock()
	return nil
}

// Final delivery is required after the worker joins. Even if the budget
// expires between these steps, a skipped flush cannot be a success.
func (fm *FirehoseManager) finishStream(ctx context.Context, ds *DeliveryStream) error {
	if err := lifecycle.Wait(ctx, ds.done); err != nil {
		return err
	}
	return fm.flushBuffer(ctx, ds)
}

func (fm *FirehoseManager) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return fm.ShutdownContext(ctx)
}
func (fm *FirehoseManager) ShutdownContext(ctx context.Context) error {
	fm.mu.Lock()
	if shutdown := fm.shutdown; shutdown != nil {
		fm.mu.Unlock()
		return shutdown.Wait(ctx)
	}
	shutdown := lifecycle.NewCompletion()
	fm.shutdown = shutdown
	streams := fm.stopStreamsLocked()
	fm.mu.Unlock()
	return shutdown.Run(func() error {
		var failures []error
		if err := fm.devStopForce(ctx); err != nil {
			failures = append(failures, err)
		}
		for _, ds := range streams {
			if err := fm.finishStream(ctx, ds); err != nil {
				failures = append(failures, err)
			}
		}
		result := errors.Join(failures...)
		if fm.dev != nil {
			if result == nil {
				fm.httpClient.CloseIdleConnections()
			}
			if evidence := fm.DevEvidence(); evidence != nil && !errors.Is(result, evidence) {
				result = errors.Join(result, evidence)
			}
		}
		return result
	})
}

func (fm *FirehoseManager) stopStreamsLocked() []*DeliveryStream {
	streams := make([]*DeliveryStream, 0, len(fm.streams))
	for _, ds := range fm.streams {
		streams = append(streams, ds)
		ds.cancel()
	}
	return streams
}
