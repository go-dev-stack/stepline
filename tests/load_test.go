//go:build load

package tests_test

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-dev-stack/stepline"
	"github.com/go-dev-stack/stepline/store/redisstore"
)

const (
	loadLimiterPerMinute  = 11960
	loadProviderPerSecond = 200
	loadJobDeadline       = 200 * time.Millisecond
	loadDuration          = 10 * time.Second
	loadCancelOneIn       = 20
)

type loadScenario struct {
	name      string
	pods      int
	workers   int
	saturated bool
}

type loadStats struct {
	fired            []time.Duration
	refused          int
	cancelled        int
	deadlineExceeded int
	otherUnexpected  int
	firstUnexpected  error
}

type loadProvider struct {
	mu       sync.Mutex
	accepted []time.Time
	calls    int
	rejected int
}

//nolint:paralleltest // Load scenarios run one at a time: a parallel one would load Redis and change the numbers.
func TestLoad(t *testing.T) {
	scenarios := []loadScenario{
		{name: "1 pod with 1 worker", pods: 1, workers: 1},
		{name: "1 pod with 20 workers", pods: 1, workers: 20},
		{name: "10 pods with 2 workers each", pods: 10, workers: 2},
		{name: "20 pods with 1 worker each", pods: 20, workers: 1},
		{name: "10 pods with 20 workers each", pods: 10, workers: 20, saturated: true},
		{name: "1 pod with 200 workers", pods: 1, workers: 200, saturated: true},
	}

	//nolint:paralleltest // Load scenarios run one at a time: a parallel one would load Redis and change the numbers.
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			runLoadScenario(t, scenario)
		})
	}
}

func runLoadScenario(t *testing.T, scenario loadScenario) {
	t.Helper()

	limiters := startLoadPods(t, scenario.pods)
	provider := &loadProvider{}
	stats := runLoadWorkers(limiters, scenario.workers, provider)

	slices.Sort(stats.fired)

	t.Logf("provider calls %d, rejected (429) %d, fires %d, refused %d, cancelled %d, "+
		"deadline exceeded %d, other unexpected %d, Wait p50 %v, Wait p99 %v",
		provider.calls, provider.rejected, len(stats.fired), stats.refused, stats.cancelled,
		stats.deadlineExceeded, stats.otherUnexpected,
		loadPercentile(stats.fired, 50), loadPercentile(stats.fired, 99))

	assert.Zero(t, provider.rejected, "the provider rejected calls")
	assert.Zero(t, stats.deadlineExceeded+stats.otherUnexpected,
		"Wait returned unexpected errors, the first one: %v", stats.firstUnexpected)

	if scenario.saturated {
		assert.Positive(t, stats.refused, "a saturated queue must refuse jobs")
	} else {
		assert.Zero(t, stats.refused, "a queue that is not saturated must refuse no job")
	}
}

func startLoadPods(t *testing.T, count int) []*stepline.Limiter {
	t.Helper()

	key := "provider-" + cryptorand.Text()
	clients := make([]*redis.Client, 0, count)
	limiters := make([]*stepline.Limiter, 0, count)

	t.Cleanup(func() {
		var shutdowns sync.WaitGroup

		for _, limiter := range limiters {
			shutdowns.Go(func() {
				_ = limiter.Shutdown(0)
			})
		}

		shutdowns.Wait()

		for _, client := range clients {
			client.Close()
		}
	})

	for range count {
		client := redis.NewClient(&redis.Options{Addr: os.Getenv(redisAddrEnv)})

		clients = append(clients, client)

		warmUpConnections(t, client)

		store, err := redisstore.NewStore(t.Context(), client, key, loadLimiterPerMinute, stepline.PerMinute)
		require.NoError(t, err)

		limiter, err := stepline.NewLimiter(&checkedStore{Store: store, t: t})
		require.NoError(t, err)

		limiters = append(limiters, limiter)
	}

	return limiters
}

func runLoadWorkers(limiters []*stepline.Limiter, workersPerPod int, provider *loadProvider) loadStats {
	perWorker := make([]loadStats, len(limiters)*workersPerPod)
	stopAt := time.Now().Add(loadDuration)

	var workers sync.WaitGroup

	for i := range perWorker {
		workers.Go(func() {
			runLoadWorker(limiters[i%len(limiters)], provider, stopAt, &perWorker[i])
		})
	}

	workers.Wait()

	var total loadStats

	for _, stats := range perWorker {
		total.add(stats)
	}

	return total
}

func runLoadWorker(limiter *stepline.Limiter, provider *loadProvider, stopAt time.Time, stats *loadStats) {
	for !time.Now().After(stopAt) {
		runLoadJob(limiter, provider, stats)
	}
}

func runLoadJob(limiter *stepline.Limiter, provider *loadProvider, stats *loadStats) {
	ctx, cancel := context.WithTimeout(context.Background(), loadJobDeadline)
	defer cancel()

	if rand.IntN(loadCancelOneIn) == 0 {
		timer := time.AfterFunc(rand.N(loadJobDeadline), cancel)
		defer timer.Stop()
	}

	start := time.Now()
	err := limiter.Wait(ctx)
	returnedAt := time.Now()

	switch {
	case err == nil:
		provider.call()

		stats.fired = append(stats.fired, returnedAt.Sub(start))

	case errors.Is(err, stepline.ErrDeadlineTooShort):
		stats.refused++

	case errors.Is(err, context.Canceled) && !errors.Is(err, stepline.ErrStoreUnavailable):
		stats.cancelled++

	case errors.Is(err, context.DeadlineExceeded):
		stats.deadlineExceeded++
		stats.keepFirstUnexpected(err)

	default:
		stats.otherUnexpected++
		stats.keepFirstUnexpected(err)
	}
}

func (p *loadProvider) call() {
	p.mu.Lock()
	defer p.mu.Unlock()

	arrivedAt := time.Now()
	p.calls++

	p.accepted = slices.DeleteFunc(p.accepted, func(at time.Time) bool {
		return arrivedAt.Sub(at) >= time.Second
	})

	if len(p.accepted) >= loadProviderPerSecond {
		p.rejected++

		return
	}

	p.accepted = append(p.accepted, arrivedAt)
}

func (s *loadStats) keepFirstUnexpected(err error) {
	if s.firstUnexpected == nil {
		s.firstUnexpected = err
	}
}

func (s *loadStats) add(other loadStats) {
	s.fired = append(s.fired, other.fired...)

	s.refused += other.refused
	s.cancelled += other.cancelled
	s.deadlineExceeded += other.deadlineExceeded
	s.otherUnexpected += other.otherUnexpected
	s.keepFirstUnexpected(other.firstUnexpected)
}

func loadPercentile(sorted []time.Duration, percent int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	return sorted[(len(sorted)*percent+99)/100-1]
}
