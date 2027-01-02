package fixture

import (
	"errors"
	"testing"
)

func TestIdempotentDestinationReturnsOneReceiptForRepeatedKey(t *testing.T) {
	destination := NewIdempotentDestination()

	first, duplicate, err := destination.Apply("payment:42", `{"amount":10}`)
	if err != nil {
		t.Fatalf("first effect: %v", err)
	}
	if duplicate {
		t.Fatal("first effect was marked as duplicate")
	}

	repeated, duplicate, err := destination.Apply("payment:42", `{"amount":10}`)
	if err != nil {
		t.Fatalf("repeated effect: %v", err)
	}
	if !duplicate {
		t.Fatal("repeated effect was not marked as duplicate")
	}
	if repeated != first {
		t.Fatalf("repeated effect returned a different receipt: first=%+v repeated=%+v", first, repeated)
	}
	if destination.Count() != 1 {
		t.Fatalf("expected one accepted effect, got %d", destination.Count())
	}
}

func TestIdempotentDestinationRequiresKey(t *testing.T) {
	destination := NewIdempotentDestination()

	if _, _, err := destination.Apply("  ", `{}`); !errors.Is(err, ErrEmptyEffectKey) {
		t.Fatalf("expected ErrEmptyEffectKey, got %v", err)
	}
}
