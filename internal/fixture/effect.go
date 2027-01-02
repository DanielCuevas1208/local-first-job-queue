package fixture

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

// ErrEmptyEffectKey means that a destination call did not include its
// idempotency key.
var ErrEmptyEffectKey = errors.New("effect idempotency key is required")

// EffectReceipt identifies one accepted effect at the fake destination.
type EffectReceipt struct {
	ReceiptID string `json:"receipt_id"`
	Key       string `json:"key"`
	Payload   string `json:"payload"`
}

// IdempotentDestination is a deterministic fake destination.
// It stores one receipt per key and returns that receipt for repeats.
type IdempotentDestination struct {
	mu       sync.Mutex
	next     uint64
	receipts map[string]EffectReceipt
	order    []EffectReceipt
}

// NewIdempotentDestination returns an empty destination fixture.
func NewIdempotentDestination() *IdempotentDestination {
	return &IdempotentDestination{receipts: make(map[string]EffectReceipt)}
}

// Apply records one effect for key. A repeat returns the original receipt and
// reports true, which models a destination that honors idempotency keys.
func (d *IdempotentDestination) Apply(key, payload string) (EffectReceipt, bool, error) {
	if strings.TrimSpace(key) == "" {
		return EffectReceipt{}, false, ErrEmptyEffectKey
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if receipt, ok := d.receipts[key]; ok {
		return receipt, true, nil
	}

	d.next++
	receipt := EffectReceipt{
		ReceiptID: fmt.Sprintf("receipt-%03d", d.next),
		Key:       key,
		Payload:   payload,
	}
	d.receipts[key] = receipt
	d.order = append(d.order, receipt)
	return receipt, false, nil
}

// Receipts returns accepted effects in insertion order.
func (d *IdempotentDestination) Receipts() []EffectReceipt {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]EffectReceipt(nil), d.order...)
}

// Count returns the number of accepted effects.
func (d *IdempotentDestination) Count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.order)
}
