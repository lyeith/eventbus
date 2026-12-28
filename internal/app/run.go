package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/cognitotrigger"
	"github.com/lyeith/eventbus/internal/consumer"
	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/devquiescence"
	"github.com/lyeith/eventbus/internal/events"
	"github.com/lyeith/eventbus/internal/eventsource"
	"github.com/lyeith/eventbus/internal/firehose"
	"github.com/lyeith/eventbus/internal/kms"
	lambdaservice "github.com/lyeith/eventbus/internal/lambda"
	"github.com/lyeith/eventbus/internal/listen"
	"github.com/lyeith/eventbus/internal/messaging"
	"github.com/lyeith/eventbus/internal/scheduler"
	"github.com/lyeith/eventbus/internal/secrets"
	"github.com/lyeith/eventbus/internal/server"
	"github.com/lyeith/eventbus/internal/ses"
	"github.com/lyeith/eventbus/internal/ssm"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func Run() error {
	cfg, err := readConfig(flag.NewFlagSet(os.Args[0], flag.ExitOnError), os.Args[1:])
	if err != nil {
		return err
	}
	return run(context.Background(), cfg)
}

func run(ctx context.Context, cfg config) (resultErr error) {
	if err := validateDevEvidenceConfig(cfg); err != nil {
		return err
	}
	if err := validateRetainedConfig(cfg); err != nil {
		return err
	}
	// Configure zerolog
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	if cfg.debug {
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
	} else {
		zerolog.SetGlobalLevel(zerolog.InfoLevel)
	}
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"})

	sockets, err := listenEventBus(cfg)
	if err != nil {
		return err
	}
	listenerOwns := false
	defer func() {
		if !listenerOwns {
			resultErr = errors.Join(resultErr, sockets.Close())
		}
	}()
	port := boundPort(sockets.aws)
	origin := cfg.host.Origin(port)
	if cfg.issuerFromListener {
		cfg.issuerBase = origin
	}

	broker := messaging.NewBroker(cfg.region, cfg.accountID, port)
	broker.SetOrigin(origin)
	firehoseManager := firehose.NewFirehoseManagerWithS3Credentials(cfg.region, cfg.accountID, cfg.s3Endpoint, firehose.S3Credentials{
		AccessKeyID: cfg.s3AccessKey, SecretAccessKey: cfg.s3SecretKey, SessionToken: cfg.s3SessionToken,
	})
	if err := firehoseManager.SetMetadataExtractor(firehose.NewGoJQMetadataExtractor()); err != nil {
		return fmt.Errorf("failed to configure Firehose metadata extraction: %w", err)
	}
	broker.SetFirehoseDelivery(firehoseManager)
	ssmStore := ssm.NewSSMStore()
	secretsStore := secrets.NewSecretsStore(cfg.region, cfg.accountID)

	// Cognito IDP-compatible local dev service. Open the SQLite store, wire
	// the issuer/JWKS bases into the server, and (optionally) apply a YAML
	// seed file. The store is always opened — even without a seed file —
	// because both authentication handlers and JWKS need the DB handle.
	cognitoStore, err := cognito.OpenCognitoStore(cfg.cognitoDB)
	if err != nil {
		return fmt.Errorf("failed to open cognito store: %w", err)
	}
	owned := &eventBusLifecycle{store: cognitoStore, firehose: firehoseManager}
	defer func() {
		if !listenerOwns {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			resultErr = errors.Join(resultErr, owned.Close(ctx))
		}
	}()
	snsCapture, err := messaging.OpenSNSCapture(cfg.snsLog)
	if err != nil {
		return fmt.Errorf("failed to open SNS capture: %w", err)
	}
	owned.sns = snsCapture
	broker.SetSNSCapture(snsCapture)
	var sesFixtures ses.SESFixtures
	if cfg.sesConfig != "" {
		sesFixtures, err = ses.LoadSESFixtures(cfg.sesConfig)
		if err != nil {
			return fmt.Errorf("failed to load SES fixtures: %w", err)
		}
	}
	capture, err := ses.OpenSESCapture(cfg.sesLog)
	if err != nil {
		return fmt.Errorf("failed to open SES capture: %w", err)
	}
	sesOptions := []ses.ManagerOption{ses.WithEventPublisher(sesSNSPublisher{broker: broker}, cfg.region, cfg.accountID)}
	if cfg.sesTracking {
		sesOptions = append(sesOptions, ses.WithDevTracking())
	}
	sesManager := ses.NewSESManager(sesFixtures, capture, sesOptions...)
	owned.ses = sesManager
	cognitoLog := cfg.cognitoLog
	if cognitoLog == "" {
		cognitoLog = "-"
	}
	notifications, err := cognito.OpenNotificationCapture(cognitoLog)
	if err != nil {
		return fmt.Errorf("failed to open Cognito notification capture: %w", err)
	}
	owned.notifications = notifications

	var triggers *cognitotrigger.Runner
	var functions *lambdaservice.Service
	var mappings *eventsource.Service
	var rules *events.Service
	var schedules *scheduler.Service
	var retained *devquiescence.Coordinator
	var retainedActivity devactivity.Activity
	var retainedSource devactivity.Source
	if cfg.retainedCallbackPort != 0 {
		retained = devquiescence.NewWithOptions(devquiescence.Options{
			Checks: []func() error{snsCapture.Err, capture.Err, notifications.Err, firehoseManager.DevEvidence, broker.DevEvidence,
				func() error { return devInvocationEvidence(functions, mappings) },
				func() error { return triggers.DevEvidence() },
				func() error {
					var evidence error
					if schedules != nil {
						evidence = schedules.DevEvidence()
					}
					if rules != nil {
						evidence = errors.Join(evidence, rules.DevEvidence())
					}
					return evidence
				},
			},
			DrainHooks: []devquiescence.DrainHook{
				{Start: func() error { return triggers.DevBeginWarmDrain() }, Resume: func() error { return triggers.DevResumeWarm() }},
				{Start: firehoseManager.DevBeginDrain, Resume: firehoseManager.DevResume},
				{Start: func() error {
					if functions != nil {
						return functions.DevBeginWarmDrain()
					}
					return nil
				}, Resume: func() error {
					if functions != nil {
						return functions.DevResumeWarm()
					}
					return nil
				}},
			},
		})
		if err := retained.SetCallbackOrigin(listen.Loopback.Origin(cfg.retainedCallbackPort)); err != nil {
			return fmt.Errorf("configure retained callback origin: %w", err)
		}
		if err := firehoseManager.SetDevActivity(retained); err != nil {
			return fmt.Errorf("configure retained Firehose ownership: %w", err)
		}
		if err := broker.SetDevActivity(retained); err != nil {
			return fmt.Errorf("configure retained SQS custody: %w", err)
		}
		retainedActivity, retainedSource = retained, retained
	}
	projectRoot := cfg.workDir
	if projectRoot == "" {
		projectRoot = findProjectRoot(".")
	}
	if err := broker.SetSNSRetryOptions(messaging.SNSRetryOptions{
		Activity: retainedActivity, RetryDelayScale: cfg.snsRetryDelayScale,
	}); err != nil {
		return fmt.Errorf("configure SNS delivery ownership: %w", err)
	}
	owned.snsDelivery = broker
	var destinations *lambdaDestinations
	if cfg.snsHTTPEndpoints != "" || cfg.lambdaEventBridgeEndpoint != "" {
		client, err := newFixtureHTTPClient(cfg.fixtureTLSCA)
		if err != nil {
			return err
		}
		defer client.CloseIdleConnections()
		if cfg.snsHTTPEndpoints != "" {
			transport, err := newSNSFixtureHTTP(cfg.snsHTTPEndpoints, client)
			if err != nil {
				return err
			}
			broker.SetSNSHTTPTransport(transport)
			if cfg.retainedCallbackPort != 0 {
				broker.SetSNSHTTPCallbackOrigin(listen.Loopback.Origin(cfg.retainedCallbackPort))
			}
		}
		if cfg.lambdaEventBridgeEndpoint != "" {
			endpoint, err := fixtureHTTPURL(cfg.lambdaEventBridgeEndpoint)
			if err != nil {
				return err
			}
			destinations = &lambdaDestinations{eventsEndpoint: endpoint, client: client}
		}
	}
	var functionHandler http.Handler
	if cfg.lambdaFunctions != "" {
		if destinations == nil {
			destinations = &lambdaDestinations{}
		}
		destinations.broker, destinations.region = broker, cfg.region
		if destinations.region == "" {
			destinations.region = "us-east-1"
		}
		storage, storageErr := newLambdaDestinationS3(cfg)
		if storageErr != nil {
			return storageErr
		}
		destinations.storage = storage
		if storage != nil {
			defer storage.CloseIdleConnections()
		}
		runner, configureErr := loadRetainedFunctions(cfg.lambdaFunctions, projectRoot, retained,
			lambdaservice.AsyncIdentity{Region: cfg.region, AccountID: cfg.accountID}, destinations)
		functions, err = runner, configureErr
		if err != nil {
			return fmt.Errorf("failed to configure Lambda functions: %w", err)
		}
		destinations.functions = runner
		owned.functions = runner
		functionHandler = runner
	}
	var mappingFunctions eventsource.FunctionInvoker
	if functions != nil {
		broker.SetLambdaDelivery(snsLambdaInvoker{runtime: functions})
		mappingFunctions = eventSourceLambdaInvoker{runtime: functions}
	}
	var deliveryCapture *eventsource.DevDeliveryCaptureConfig
	if cfg.sqsDeliveryLog != "" {
		deliveryCapture = &eventsource.DevDeliveryCaptureConfig{LogPath: cfg.sqsDeliveryLog}
	}
	mappings, err = eventsource.New(eventsource.Options{Region: cfg.region, AccountID: cfg.accountID, Dev: eventsource.DevOptions{Source: retainedSource, Activity: retainedActivity, DeliveryCapture: deliveryCapture}}, sqsMappingSource{broker: broker}, mappingFunctions)
	if err != nil {
		return fmt.Errorf("failed to configure Lambda event-source mappings: %w", err)
	}
	owned.mappings = mappings
	if functions != nil {
		if err := validateDevEvidencePaths(functions.DevDiagnosticsPath(), mappings.DeliveryLogPath(), cfg.snsLog, cfg.sesLog, cognitoLog); err != nil {
			return fmt.Errorf("configure private evidence paths: %w", err)
		}
	}
	triggers, err = loadCognitoTriggersWithActivity(cfg.cognitoTriggers, projectRoot, retainedActivity)
	if err != nil {
		return fmt.Errorf("failed to configure Cognito triggers: %w", err)
	}
	if triggers != nil {
		owned.triggers = triggers
	}
	keys := kms.New()
	cognitoOptions := cognito.Options{Region: cfg.region, AccountID: cfg.accountID, DevProfile: cfg.cognitoProfile, Notifications: notifications, IssuerBase: cfg.issuerBase, AccessTokenTTL: cfg.accessTokenTTL, RefreshTokenTTL: cfg.refreshTokenTTL}
	if triggers != nil {
		cognitoOptions.Triggers = triggers
		cognitoOptions.EmailSender = NewCognitoEmailSender(triggers, keys)
	}
	jwksURL := cfg.jwksBase
	if jwksURL == "" {
		jwksURL = cfg.issuerBase
	}
	var rotationInvoker secrets.RotationInvoker
	var schedulerInvoker scheduler.TargetInvoker
	var eventsInvoker events.TargetInvoker
	if functions != nil {
		rotationInvoker = rotationLambdaInvoker{runtime: functions}
		schedulerInvoker = asyncLambdaTargetInvoker{runtime: functions}
		eventsInvoker = asyncLambdaTargetInvoker{runtime: functions}
	}
	rotation := secrets.NewRotationService(secretsStore, rotationInvoker, secrets.RotationOptions{})
	owned.rotation = rotation
	var groups []string
	if cfg.schedulerGroups != "" {
		groups = strings.Split(cfg.schedulerGroups, ",")
		for i := range groups {
			groups[i] = strings.TrimSpace(groups[i])
		}
	}
	schedules, err = scheduler.New(scheduler.Options{Region: cfg.region, AccountID: cfg.accountID, Dev: scheduler.DevOptions{
		Groups: groups, ExactSeconds: cfg.schedulerExactSeconds, Source: retainedSource,
		Observe: func(outcome scheduler.Outcome) {
			log.Info().Str("schedule_arn", outcome.ScheduleARN).Str("status", outcome.Status).Str("code", outcome.Code).Int("attempts", outcome.Attempts).Msg("Scheduler target admission completed")
		},
	}}, schedulerInvoker)
	if err != nil {
		return fmt.Errorf("failed to configure Scheduler: %w", err)
	}
	owned.scheduler = schedules
	rules, err = events.New(events.Options{Region: cfg.region, AccountID: cfg.accountID, Dev: events.DevOptions{
		Source: retainedSource,
		Observe: func(outcome events.Outcome) {
			log.Info().Str("rule_arn", outcome.RuleARN).Str("event_id", outcome.EventID).Str("target_id", outcome.TargetID).Str("status", outcome.Status).Str("code", outcome.Code).Int("attempts", outcome.Attempts).Msg("EventBridge target admission completed")
		},
	}}, eventsInvoker)
	if err != nil {
		return fmt.Errorf("failed to configure EventBridge Rules: %w", err)
	}
	owned.events = rules
	sesHandler := ses.NewHandler(sesManager)
	services := server.Services{
		Messaging:      messaging.NewHandler(broker),
		Lambda:         functionHandler,
		EventSources:   eventsource.NewHandler(mappings),
		Scheduler:      scheduler.NewHandler(schedules),
		Events:         events.NewHandler(rules),
		Firehose:       firehose.NewHandler(firehoseManager),
		SSM:            ssm.NewHandler(ssmStore),
		Secrets:        secrets.NewHandler(secretsStore, rotation),
		Cognito:        cognito.NewHandler(cognitoStore, cognitoOptions),
		SES:            sesHandler,
		KMS:            keys,
		CognitoURLs:    &server.CognitoURLs{Issuer: strings.TrimRight(cfg.issuerBase, "/"), JWKS: strings.TrimRight(jwksURL, "/")},
		QueryBodyLimit: ses.QueryBodyLimit,
	}
	if functions != nil {
		services.LambdaDev = lambdaservice.NewDevAsyncHandler(functions)
		services.LambdaWarmDev = lambdaservice.NewDevWarmHandler(functions)
		services.LambdaWorkerDev = lambdaservice.NewDevWorkerCrashHandler(functions)
	}
	if triggers != nil {
		services.CognitoDev = cognitotrigger.NewDevReloadHandler(triggers)
	}
	if retained != nil {
		services = retainedServices(services)
	}
	var router http.Handler = withDevSES(server.New(services), sesHandler, sesHandler)
	if functions != nil {
		router = withDevLambdaReload(router, functions, cfg.lambdaFunctions, projectRoot)
	}
	if cfg.cognitoPools != "" {
		seed, err := cognito.LoadCognitoSeed(cfg.cognitoPools)
		if err != nil {
			return fmt.Errorf("failed to load cognito seed: %w", err)
		}
		if err := cognito.ApplyCognitoSeed(context.Background(), cognitoStore, seed); err != nil {
			return fmt.Errorf("failed to apply cognito seed: %w", err)
		}
		log.Info().Int("pools", len(seed.Pools)).Str("file", cfg.cognitoPools).Msg("Cognito seed applied")
	}

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	owned.cancel = cancelWorkers
	defer cancelWorkers() // On unsuccessful HTTP drain, stop producers but do not close their resources.
	owned.requeueDone = broker.StartRequeueLoop(workerCtx)
	owned.sessionsDone = cognito.StartChallengeCleanup(workerCtx, cognitoStore, 60*time.Second)

	// Start Lambda consumer pollers if configured.
	var consumerManager *consumer.ConsumerManager
	if cfg.consumersFile != "" {
		consumersConfig, err := consumer.LoadConsumerConfig(cfg.consumersFile)
		if err != nil {
			return fmt.Errorf("failed to load consumer config: %w", err)
		}

		consumerManager = consumer.NewConsumerManager(broker, projectRoot)
		owned.consumers = consumerManager
		consumerManager.Start(workerCtx, consumersConfig.Consumers)
		log.Info().Int("consumers", len(consumersConfig.Consumers)).Str("workDir", projectRoot).Msg("Lambda pollers started")
	}

	httpServer := &http.Server{
		Handler:        router,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		IdleTimeout:    60 * time.Second,
		MaxHeaderBytes: 1 << 16,
	}

	var devHTTP *devRetainedHTTP
	if retained != nil {
		httpServer.WriteTimeout = 0 // Controls use their explicit bounded deadline, up to five minutes.
		cleanup, err := retainedCleanupInvocations(retained, functions, cfg.retainedCleanupFunctions, cfg.region, cfg.accountID, router)
		if err != nil {
			return fmt.Errorf("configure retained cleanup targets: %w", err)
		}
		httpServer.Handler, devHTTP = newRetainedHTTP(retained, router, cleanup)
	}
	shutdown := newEventBusListener(httpServer, owned, cfg.shutdownTimeout)
	shutdown.sockets = sockets
	shutdown.devRetained = devHTTP
	shutdown.shutdownPolicy = cfg.shutdownPolicy
	listenerOwns = true
	return shutdown.Run(ctx)
}
