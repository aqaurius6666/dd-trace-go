// Package dyngo (internal test) — reproducer for dataBroadcaster memory leak.
//
// Bug: operation.disable() clears eventRegister but NOT dataBroadcaster.
// Every per-request ServiceEntrySpanOperation gets 3 data listeners added by
// AppsecSpanTransport.OnServiceEntryStart. When the child waf.ContextOperation
// is finished (the only FinishOperation call in the hot path), it disables
// itself but the parent ServiceEntrySpanOperation is NEVER finished, leaving
// its dataBroadcaster.listeners growing forever.
package dyngo

import (
	"fmt"
	"runtime"
	"testing"
)

// dataListenerCount returns the total number of data listeners registered on op.
// Used to assert that listeners accumulate (bug) vs are cleared (fix).
func dataListenerCount(op *operation) int {
	op.dataBroadcaster.mu.RLock()
	defer op.dataBroadcaster.mu.RUnlock()
	total := 0
	for _, listeners := range op.dataBroadcaster.listeners {
		total += len(listeners)
	}
	return total
}

type (
	parentOp  struct{ Operation }
	parentArg struct{}
	parentRes struct{}
	childOp   struct{ Operation }
	childArg  struct{}
	childRes  struct{}
	tagEvent  struct{ val string }
)

func (parentArg) IsArgOf(*parentOp)  {}
func (parentRes) IsResultOf(*parentOp) {}
func (childArg) IsArgOf(*childOp)   {}
func (childRes) IsResultOf(*childOp) {}

// TestDataBroadcasterNotClearedOnDisable directly proves the bug:
// after disable(), dataBroadcaster.listeners is still non-nil.
func TestDataBroadcasterNotClearedOnDisable(t *testing.T) {
	op := &operation{}

	// Register 3 data listeners — mirrors AppsecSpanTransport.OnServiceEntryStart.
	addDataListener(&op.dataBroadcaster, DataListener[tagEvent](func(e tagEvent) {}))
	addDataListener(&op.dataBroadcaster, DataListener[tagEvent](func(e tagEvent) {}))
	addDataListener(&op.dataBroadcaster, DataListener[tagEvent](func(e tagEvent) {}))

	before := dataListenerCount(op)
	if before != 3 {
		t.Fatalf("expected 3 listeners before disable, got %d", before)
	}

	op.disable()

	after := dataListenerCount(op)
	// BUG: after is still 3, not 0.
	// With the fix (adding op.dataBroadcaster.clear() in disable()), after == 0.
	if after != 0 {
		t.Errorf("BUG CONFIRMED: dataBroadcaster has %d listeners after disable(), expected 0", after)
		t.Log("Fix: add op.dataBroadcaster.clear() inside operation.disable()")
	} else {
		t.Log("PASS: dataBroadcaster correctly cleared on disable()")
	}
}

// TestListenerAccumulationPerRequest simulates the request lifecycle and shows
// that listener slices grow without bound because the parent op (ServiceEntrySpanOperation)
// is never finished — only the child (waf.ContextOperation) is.
func TestListenerAccumulationPerRequest(t *testing.T) {
	rootOp := NewRootOperation()
	SwapRootOperation(rootOp)

	// Mirror AppsecSpanTransport: on every parentOp start, register 3 data listeners.
	On(rootOp, func(op *parentOp, _ parentArg) {
		OnData(op, DataListener[tagEvent](func(e tagEvent) { _ = e.val }))
		OnData(op, DataListener[tagEvent](func(e tagEvent) { _ = e.val }))
		OnData(op, DataListener[tagEvent](func(e tagEvent) { _ = e.val }))
	})

	const requests = 2000
	heapBefore := heapAllocKB()

	// Simulate requests: parentOp created and listeners added, but NEVER finished.
	// childOp (mirrors waf.ContextOperation) IS finished.
	for i := 0; i < requests; i++ {
		pOp := &parentOp{Operation: NewOperation(rootOp)}
		StartOperation(pOp, parentArg{})

		cOp := &childOp{Operation: NewOperation(pOp)}
		StartOperation(cOp, childArg{})
		FinishOperation(cOp, childRes{}) // parentOp never finished — the bug
	}

	runtime.GC()
	runtime.GC()
	heapAfter := heapAllocKB()

	fmt.Printf("HeapAlloc before: %d KB\n", heapBefore)
	fmt.Printf("HeapAlloc after %d requests: %d KB  (delta: +%d KB)\n",
		requests, heapAfter, heapAfter-heapBefore)

	// With the bug: heap grows because parentOps and their dataBroadcaster closures
	// are not GCed (listeners hold references back to op, and the root's eventRegister
	// may retain event listeners on child ops via the bubbled start event).
	// With orchestrion enabled (production): GLS also retains parentOp forever.
	if heapAfter > heapBefore+512 {
		t.Errorf("LEAK: heap grew by %d KB over %d requests — dataBroadcaster listeners not released",
			heapAfter-heapBefore, requests)
	}
}

func heapAllocKB() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc / 1024
}
