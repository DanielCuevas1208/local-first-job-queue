// Package recovery contains the deterministic crash-recovery showcase.
package recovery

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"time"

	"github.com/local-first-job-queue/internal/fixture"
	"github.com/local-first-job-queue/internal/queue"
	"github.com/local-first-job-queue/internal/worker"
)

const (
	leaseDuration = 80 * time.Millisecond
	operationWait = 2 * time.Second
)

// Result contains the evidence produced by one recovery demonstration.
type Result struct {
	JobID                     string
	FirstReceipt              fixture.EffectReceipt
	SecondReceipt             fixture.EffectReceipt
	SecondAttemptDeduplicated bool
	EffectCount               int
	StaleAcknowledgeError     error
	Events                    []queue.Event
}

// Run starts two worker instances on one temporary SQLite file.
// Worker A applies an effect and terminates before acknowledgement.
// Worker B recovers the lease, retries the effect, and acknowledges the job.
func Run(kind string) (Result, error) {
	if kind == "" {
		kind = "recovery"
	}

	path, cleanup, err := temporaryDatabase()
	if err != nil {
		return Result{}, err
	}
	defer cleanup()

	storeA, err := queue.NewSQLiteStore(path)
	if err != nil {
		return Result{}, fmt.Errorf("open worker A store: %w", err)
	}
	defer storeA.Close()
	storeB, err := queue.NewSQLiteStore(path)
	if err != nil {
		return Result{}, fmt.Errorf("open worker B store: %w", err)
	}
	defer storeB.Close()

	queueA := queue.NewQueue(storeA)
	queueB := queue.NewQueue(storeB)
	job, err := queueA.Enqueue(kind, `{"name":"payment-notification","amount":42}`, queue.WithIdempotencyKey("recovery:"+kind))
	if err != nil {
		return Result{}, fmt.Errorf("enqueue recovery job: %w", err)
	}

	destination := fixture.NewIdempotentDestination()
	effectKey := "destination:" + job.ID
	firstClaim := make(chan queue.Job, 1)
	firstReceipt := make(chan fixture.EffectReceipt, 1)

	workerA := worker.NewWorker(queueA, func(_ context.Context, leased queue.Job) error {
		receipt, duplicate, err := destination.Apply(effectKey, leased.Payload)
		if err != nil {
			return err
		}
		if duplicate {
			return errors.New("worker A unexpectedly deduplicated its first effect")
		}
		firstClaim <- leased
		firstReceipt <- receipt
		// Goexit models a process that terminates after the external effect.
		// The worker cannot acknowledge or fail the lease after this point.
		runtime.Goexit()
		return nil
	}, kind,
		worker.WithPollInterval(time.Millisecond),
		worker.WithLeaseDuration(leaseDuration),
		worker.WithLeaseRenewalInterval(time.Hour),
	)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	doneA := make(chan error, 1)
	go func() { doneA <- workerA.Run(ctxA) }()

	var claimed queue.Job
	select {
	case claimed = <-firstClaim:
	case <-time.After(operationWait):
		cancelA()
		<-doneA
		return Result{}, errors.New("worker A did not apply its effect")
	}
	first := <-firstReceipt
	workerA.Stop()
	if err := waitForRun(doneA); err != nil {
		return Result{}, fmt.Errorf("stop worker A: %w", err)
	}
	if claimed.LeasedUntil == nil {
		return Result{}, errors.New("worker A did not receive a lease deadline")
	}
	if err := waitUntil(func() bool { return time.Now().After(*claimed.LeasedUntil) }); err != nil {
		return Result{}, fmt.Errorf("wait for expired lease: %w", err)
	}

	secondReceipt := make(chan fixture.EffectReceipt, 1)
	secondDuplicate := make(chan bool, 1)
	workerB := worker.NewWorker(queueB, func(_ context.Context, leased queue.Job) error {
		receipt, duplicate, err := destination.Apply(effectKey, leased.Payload)
		if err == nil {
			secondReceipt <- receipt
			secondDuplicate <- duplicate
		}
		return err
	}, kind,
		worker.WithPollInterval(time.Millisecond),
		worker.WithLeaseDuration(time.Second),
		worker.WithLeaseRenewalInterval(time.Hour),
	)

	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	doneB := make(chan error, 1)
	go func() { doneB <- workerB.Run(ctxB) }()

	var second fixture.EffectReceipt
	var deduplicated bool
	select {
	case second = <-secondReceipt:
		deduplicated = <-secondDuplicate
	case <-time.After(operationWait):
		cancelB()
		<-doneB
		return Result{}, errors.New("worker B did not retry the effect")
	}
	if err := waitForCondition(func() (bool, error) {
		current, err := storeB.GetJob(job.ID)
		return err == nil && current.State == queue.StateCompleted, err
	}); err != nil {
		cancelB()
		<-doneB
		return Result{}, fmt.Errorf("wait for worker B acknowledgement: %w", err)
	}
	workerB.Stop()
	if err := waitForRun(doneB); err != nil {
		return Result{}, fmt.Errorf("stop worker B: %w", err)
	}

	staleErr := queueA.AcknowledgeLease(job.ID, claimed.LeaseToken)
	events, err := storeA.GetJobEvents(job.ID)
	if err != nil {
		return Result{}, fmt.Errorf("read recovery events: %w", err)
	}
	if !errors.Is(staleErr, queue.ErrLeaseLost) {
		return Result{}, fmt.Errorf("stale acknowledgement returned %v, want %v", staleErr, queue.ErrLeaseLost)
	}
	if !deduplicated || destination.Count() != 1 || first.ReceiptID != second.ReceiptID {
		return Result{}, fmt.Errorf("effect deduplication failed: duplicate=%t effects=%d first=%s second=%s", deduplicated, destination.Count(), first.ReceiptID, second.ReceiptID)
	}
	if !hasRecoveryTransfer(events) {
		return Result{}, fmt.Errorf("recovery event sequence is incomplete: %v", eventTypes(events))
	}

	return Result{
		JobID:                     job.ID,
		FirstReceipt:              first,
		SecondReceipt:             second,
		SecondAttemptDeduplicated: deduplicated,
		EffectCount:               destination.Count(),
		StaleAcknowledgeError:     staleErr,
		Events:                    events,
	}, nil
}

func temporaryDatabase() (string, func(), error) {
	file, err := os.CreateTemp("", "jobqueue-recovery-*.db")
	if err != nil {
		return "", nil, fmt.Errorf("create recovery database: %w", err)
	}
	path := file.Name()
	if err := file.Close(); err != nil {
		return "", nil, fmt.Errorf("close recovery database: %w", err)
	}
	cleanup := func() {
		for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
			_ = os.Remove(path + suffix)
		}
	}
	return path, cleanup, nil
}

func waitForRun(done <-chan error) error {
	select {
	case err := <-done:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	case <-time.After(operationWait):
		return errors.New("worker did not stop")
	}
}

func waitUntil(condition func() bool) error {
	return waitForCondition(func() (bool, error) { return condition(), nil })
}

func waitForCondition(condition func() (bool, error)) error {
	deadline := time.Now().Add(operationWait)
	for {
		ok, err := condition()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("condition was not met")
		}
		time.Sleep(time.Millisecond)
	}
}

func hasRecoveryTransfer(events []queue.Event) bool {
	want := []queue.EventType{
		queue.EventEnqueued,
		queue.EventLeased,
		queue.EventRecovered,
		queue.EventLeased,
		queue.EventAcknowledged,
	}
	if len(events) != len(want) {
		return false
	}
	for i, event := range events {
		if event.EventType != want[i] {
			return false
		}
	}
	return true
}

func eventTypes(events []queue.Event) []queue.EventType {
	types := make([]queue.EventType, 0, len(events))
	for _, event := range events {
		types = append(types, event.EventType)
	}
	return types
}
