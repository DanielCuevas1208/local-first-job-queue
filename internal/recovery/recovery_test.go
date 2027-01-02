package recovery

import (
	"errors"
	"testing"

	"github.com/local-first-job-queue/internal/queue"
)

func TestRunShowsLeaseTransferAndOneExternalEffect(t *testing.T) {
	result, err := Run("test")
	if err != nil {
		t.Fatalf("run recovery demonstration: %v", err)
	}

	if result.SecondReceipt != result.FirstReceipt {
		t.Fatalf("expected the retry to reuse the first receipt: first=%+v second=%+v", result.FirstReceipt, result.SecondReceipt)
	}
	if !result.SecondAttemptDeduplicated {
		t.Fatal("expected the second attempt to be deduplicated")
	}
	if result.EffectCount != 1 {
		t.Fatalf("expected one external effect, got %d", result.EffectCount)
	}
	if !errors.Is(result.StaleAcknowledgeError, queue.ErrLeaseLost) {
		t.Fatalf("expected stale acknowledgement to fail with ErrLeaseLost, got %v", result.StaleAcknowledgeError)
	}

	want := []queue.EventType{
		queue.EventEnqueued,
		queue.EventLeased,
		queue.EventRecovered,
		queue.EventLeased,
		queue.EventAcknowledged,
	}
	if len(result.Events) != len(want) {
		t.Fatalf("expected %d events, got %d: %+v", len(want), len(result.Events), result.Events)
	}
	for i, event := range result.Events {
		if event.EventType != want[i] {
			t.Errorf("event %d: expected %s, got %s", i, want[i], event.EventType)
		}
	}
}
