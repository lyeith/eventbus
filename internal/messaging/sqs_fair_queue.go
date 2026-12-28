package messaging

import (
	"maps"
	"slices"
	"time"
)

const (
	sqsFairMinInFlight    = 30
	sqsFairShareDivisor   = 10
	sqsFairHistoryMinutes = 5
	sqsFairHistoryWindow  = sqsFairHistoryMinutes * time.Minute
)

// The queue lock protects fair-queue state. Current concurrency is derived from the
// leases themselves. Recent completed leases contribute millisecond samples to
// a fixed set of time buckets, aggregated per group without retaining receipts.
type sqsFairQueue struct {
	history [sqsFairHistoryMinutes]sqsFairTimeBucket
}

type sqsFairTimeBucket struct {
	minute      int64
	totalMillis int64
	groupMillis map[string]int64
}

func (fair *sqsFairQueue) expire(now time.Time) {
	cutoff := now.Unix()/60 - sqsFairHistoryMinutes
	for index := range fair.history {
		bucket := &fair.history[index]
		if bucket.totalMillis > 0 && bucket.minute <= cutoff {
			*bucket = sqsFairTimeBucket{}
		}
	}
}

// Visibility can expire during redrive, before the next maintenance pass.
func sqsFairLeaseTime(message *Message, end time.Time) (time.Time, int64) {
	if message.ReceivedAt.IsZero() {
		return end, 0
	}
	if message.VisibleAt.Before(end) {
		end = message.VisibleAt
	}
	return end, max(0, min(sqsFairHistoryWindow, end.Sub(message.ReceivedAt)).Milliseconds())
}

func (fair *sqsFairQueue) finish(message *Message, end time.Time) {
	// Attribute an expired delivery to its actual end, even if maintenance
	// observed it later. Never overwrite a newer bucket at the same index.
	end, elapsed := sqsFairLeaseTime(message, end)
	if elapsed == 0 {
		return
	}
	minute := end.Unix() / 60
	bucket := &fair.history[minute%sqsFairHistoryMinutes]
	if bucket.totalMillis > 0 && bucket.minute > minute {
		return
	}
	if bucket.minute != minute {
		*bucket = sqsFairTimeBucket{minute: minute}
	}
	bucket.totalMillis += elapsed
	if message.GroupID != "" {
		if bucket.groupMillis == nil {
			bucket.groupMillis = make(map[string]int64)
		}
		bucket.groupMillis[message.GroupID] += elapsed
	}
}

type sqsFairTenant struct {
	inFlight int
	millis   int64
}

// standardReceiveOrderLocked returns a permutation only when a visible
// candidate needs priority. Ranking must never reorder the waiting queue:
// byte admission, source filters and per-receive limits can leave any subset.
func standardReceiveOrderLocked(q *queueState, now time.Time) []int {
	if len(q.messages) < 2 {
		return nil
	}
	// Bound scratch space by the smaller side of the competition. When
	// few records are waiting, count individual leases only for their groups.
	active := make(map[string]sqsFairTenant)
	restrict := len(q.messages) <= len(q.inFlight)
	if restrict {
		for _, message := range q.messages {
			if !now.Before(message.VisibleAt) {
				active[message.GroupID] = sqsFairTenant{}
			}
		}
		if len(active) < 2 {
			return nil
		}
	}
	// All work contributes to the denominator, including ungrouped leases.
	var totalMillis int64
	inFlight := 0
	for _, message := range q.inFlight {
		_, elapsed := sqsFairLeaseTime(message, now)
		totalMillis += elapsed
		current := now.Before(message.VisibleAt)
		if current {
			inFlight++
		}
		group := message.GroupID
		usage, waiting := active[group]
		if group != "" && (!restrict || waiting) {
			if current {
				usage.inFlight++
			}
			usage.millis += elapsed
			active[group] = usage
		}
	}
	var history bool
	for _, bucket := range q.fairQueue.history {
		totalMillis += bucket.totalMillis
		history = history || len(bucket.groupMillis) != 0
	}

	// Rank zero is quiet. Noisy tenants fill the remaining slots in order
	// of increasing concurrency, including slow tenants with no active lease.
	noisy := make(map[string]int)
	rank := func(group string, usage sqsFairTenant) {
		if history {
			for _, bucket := range q.fairQueue.history {
				usage.millis += bucket.groupMillis[group]
			}
		}
		many := usage.inFlight >= sqsFairMinInFlight && usage.inFlight > inFlight/sqsFairShareDivisor
		if many || usage.millis > totalMillis/sqsFairShareDivisor {
			noisy[group] = usage.inFlight + 1
		}
	}
	for group, usage := range active {
		if group != "" {
			rank(group, usage)
		}
	}
	if history && !restrict {
		for _, message := range q.messages {
			group := message.GroupID
			if _, counted := active[group]; !counted && group != "" && noisy[group] == 0 {
				rank(group, sqsFairTenant{})
			}
		}
	}
	if len(noisy) == 0 {
		return nil
	}
	return fairCandidateOrder(q.messages, noisy, now)
}

// Each noisy group exceeds a tenth of one of two totals. Sort the handful
// of distinct ranks, then place indices in queue order within each rank.
func fairCandidateOrder(messages []*Message, noisy map[string]int, now time.Time) []int {
	offsets := make(map[int]int)
	previous := 0
	reorder := false
	for _, message := range messages {
		rank := noisy[message.GroupID]
		offsets[rank]++
		if !now.Before(message.VisibleAt) {
			reorder = reorder || rank < previous
			previous = rank
		}
	}
	if !reorder {
		return nil
	}
	next := 0
	for _, rank := range slices.Sorted(maps.Keys(offsets)) {
		count := offsets[rank]
		offsets[rank] = next
		next += count
	}
	order := make([]int, len(messages))
	for i, message := range messages {
		rank := noisy[message.GroupID]
		order[offsets[rank]] = i
		offsets[rank]++
	}
	return order
}
