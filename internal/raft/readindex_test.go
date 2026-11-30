// Copyright 2017-2020 Lei Ni (nilei81@gmail.com) and other contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"testing"

	"github.com/lni/dragonboat/v4/raftpb"
)

func getTestSystemCtx(v uint64) raftpb.SystemCtx {
	return raftpb.SystemCtx{
		Low:  v,
		High: v + 1,
	}
}

func TestSameCtxCanNotBeAddedTwice(t *testing.T) {
	r := newReadIndex()
	r.addRequest(1, 5, getTestSystemCtx(10001), 1)
	if len(r.pending) != 1 {
		t.Errorf("unexpected pending count %d", len(r.pending))
	}
	r.addRequest(2, 5, getTestSystemCtx(10001), 2)
	if len(r.pending) != 1 {
		t.Errorf("added twice")
	}
}

func TestInconsistentPendingQueue(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			return
		}
		t.Errorf("panic not triggered")
	}()
	r := newReadIndex()
	r.addRequest(1, 5, getTestSystemCtx(10001), 1)
	r.queue = append(r.queue, getTestSystemCtx(10003))
	r.addRequest(2, 5, getTestSystemCtx(10002), 2)
}

func TestReadIndexRequestCanBeAdded(t *testing.T) {
	r := newReadIndex()
	r.addRequest(1, 5, getTestSystemCtx(10001), 1)
	r.addRequest(2, 5, getTestSystemCtx(10002), 2)
	if !r.hasPendingRequest() {
		t.Errorf("hasPendingRequest %t, want true", r.hasPendingRequest())
	}
	if len(r.queue) != 2 || len(r.pending) != 2 {
		t.Errorf("request not recorded")
	}
	p, ok := r.pending[getTestSystemCtx(10002)]
	if !ok {
		t.Errorf("pending request 2 not recorded")
	}
	if p.index != 2 {
		t.Errorf("index %d, want 2", p.index)
	}
	if p.from != 2 {
		t.Errorf("from %d, want 2", p.from)
	}
	if p.term != 5 {
		t.Errorf("term %d, want 5", p.term)
	}
	if p.ctx != getTestSystemCtx(10002) {
		t.Errorf("ctx %v, want 10002", p.ctx)
	}
	ctx := r.peepCtx()
	if ctx != getTestSystemCtx(10002) {
		t.Errorf("ctx %v, want 10002", ctx)
	}
}

func TestReadIndexChecksInputIndex(t *testing.T) {
	defer func() {
		checked := false
		if r := recover(); r != nil {
			checked = true
		}
		if !checked {
			t.Error("did not check input index")
		}
	}()

	r := newReadIndex()
	ctx := getTestSystemCtx(10001)
	ctx2 := getTestSystemCtx(10002)
	ctx3 := getTestSystemCtx(10003)
	r.addRequest(3, 5, ctx, 1)
	r.addRequest(5, 5, ctx2, 3)
	r.addRequest(4, 5, ctx3, 2)
}

func TestAddConfirmationChecksInconsistentPendingQueue(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			return
		}
		t.Errorf("panic not triggered")
	}()
	r := newReadIndex()
	ctx := getTestSystemCtx(10001)
	ctx2 := getTestSystemCtx(10002)
	ctx3 := getTestSystemCtx(10003)
	r.addRequest(3, 5, ctx2, 1)
	r.addRequest(4, 5, ctx, 3)
	r.addRequest(5, 5, ctx3, 2)
	q := r.queue
	r.queue = append([]raftpb.SystemCtx{}, getTestSystemCtx(10004))
	r.queue = append(r.queue, q...)
	r.confirm(ctx, 1, 5, 3)
	r.confirm(ctx, 3, 5, 3)
}

func TestReadIndexLeaderCanBeConfirmed(t *testing.T) {
	r := newReadIndex()
	ctx := getTestSystemCtx(10001)
	ctx2 := getTestSystemCtx(10002)
	ctx3 := getTestSystemCtx(10003)
	r.addRequest(3, 5, ctx2, 1)
	r.addRequest(4, 5, ctx, 3)
	r.addRequest(5, 5, ctx3, 2)
	ris := r.confirm(ctx, 1, 5, 3)
	if ris != nil {
		t.Errorf("ris confirmed too early")
	}
	ris = r.confirm(ctx, 3, 5, 3)
	if len(ris) != 2 {
		t.Fatalf("failed to confirm leader in ReadIndex")
	}
	if ris[1].index != 4 {
		t.Errorf("index %d, want 4", ris[1].index)
	}
	if ris[1].from != 3 {
		t.Errorf("from %d, want 3", ris[1].from)
	}
	if ris[1].ctx != ctx {
		t.Errorf("ctx %v, want %v", ris[1].ctx, ctx)
	}
	if ris[0].index != 4 {
		t.Errorf("index %d, want 4", ris[0].index)
	}
	if ris[0].from != 1 {
		t.Errorf("from %d, want 1", ris[0].from)
	}
	if ris[0].ctx != getTestSystemCtx(10002) {
		t.Errorf("ctx %d, want %v", ris[0].ctx, getTestSystemCtx(10002))
	}
	if len(r.pending) != 1 || len(r.queue) != 1 {
		t.Errorf("cofirmed requet not removed")
	}
}

func TestReadIndexRejectsConfirmationFromDifferentTerm(t *testing.T) {
	r := newReadIndex()
	ctx := getTestSystemCtx(10001)
	r.addRequest(3, 5, ctx, 1)
	// heartbeat responses delivered after the node moved to a new term must
	// never confirm the request nor record any confirmation.
	if ris := r.confirm(ctx, 2, 6, 3); ris != nil {
		t.Fatalf("stale term confirmation unexpectedly succeeded")
	}
	if len(r.pending[ctx].confirmed) != 0 {
		t.Fatalf("stale term confirmation was recorded")
	}
	if ris := r.confirm(ctx, 3, 6, 3); ris != nil {
		t.Fatalf("stale term confirmation unexpectedly succeeded")
	}
	if len(r.pending) != 1 || len(r.queue) != 1 {
		t.Errorf("request should stay pending, pending %d queue %d",
			len(r.pending), len(r.queue))
	}
	// confirmations in the original term still work normally.
	if ris := r.confirm(ctx, 2, 5, 3); ris != nil {
		t.Fatalf("same term confirmation completed too early")
	}
	ris := r.confirm(ctx, 3, 5, 3)
	if len(ris) != 1 {
		t.Fatalf("same term confirmation failed")
	}
}

func TestDuplicatedConfirmationDoesNotAdvanceTwice(t *testing.T) {
	r := newReadIndex()
	ctx := getTestSystemCtx(10001)
	r.addRequest(3, 5, ctx, 1)
	// quorum is 3 on a 5 node shard, one remote confirmation is not enough.
	if ris := r.confirm(ctx, 2, 5, 3); ris != nil {
		t.Fatalf("confirmed too early")
	}
	// the same remote re-sending its heartbeat response must be ignored.
	if ris := r.confirm(ctx, 2, 5, 3); ris != nil {
		t.Fatalf("duplicated confirmation counted twice")
	}
	if len(r.pending[ctx].confirmed) != 1 {
		t.Fatalf("duplicated confirmation recorded")
	}
	// a second distinct remote still reaches quorum exactly once.
	ris := r.confirm(ctx, 3, 5, 3)
	if len(ris) != 1 {
		t.Fatalf("failed to reach quorum, got %d statuses", len(ris))
	}
	// once confirmed the request is gone, further responses are no-ops.
	if ris := r.confirm(ctx, 4, 5, 3); ris != nil {
		t.Fatalf("confirmation after completion not idempotent")
	}
}

func TestReadIndexCanRemoveRequest(t *testing.T) {
	r := newReadIndex()
	ctx1 := getTestSystemCtx(10001)
	ctx2 := getTestSystemCtx(10002)
	ctx3 := getTestSystemCtx(10003)
	r.addRequest(3, 5, ctx1, 1)
	r.addRequest(4, 5, ctx2, 2)
	r.addRequest(5, 5, ctx3, 3)
	if !r.removeRequest(ctx2) {
		t.Fatalf("failed to remove pending request")
	}
	if _, ok := r.pending[ctx2]; ok {
		t.Fatalf("removed request still in pending map")
	}
	if len(r.queue) != 2 || r.queue[0] != ctx1 || r.queue[1] != ctx3 {
		t.Fatalf("queue not updated correctly: %v", r.queue)
	}
	// removing an unknown or already removed request is a no-op.
	if r.removeRequest(ctx2) {
		t.Fatalf("removing unknown request reported success")
	}
	// remaining requests can still be confirmed in queue order.
	if ris := r.confirm(ctx3, 2, 5, 3); ris != nil {
		t.Fatalf("confirmed too early")
	}
	ris := r.confirm(ctx3, 4, 5, 3)
	if len(ris) != 2 {
		t.Fatalf("expected both remaining requests confirmed, got %d", len(ris))
	}
}

func TestReadIndexFailAllReturnsAndClearsPendingRequests(t *testing.T) {
	r := newReadIndex()
	ctx1 := getTestSystemCtx(10001)
	ctx2 := getTestSystemCtx(10002)
	r.addRequest(3, 5, ctx1, 1)
	r.addRequest(4, 5, ctx2, 2)
	failed := r.failAll()
	if len(failed) != 2 {
		t.Fatalf("expected 2 failed requests, got %d", len(failed))
	}
	if failed[0].ctx != ctx1 || failed[1].ctx != ctx2 {
		t.Fatalf("failed requests returned out of order")
	}
	if len(r.pending) != 0 || len(r.queue) != 0 {
		t.Fatalf("readIndex not cleared")
	}
	// failAll on an empty readIndex is harmless.
	if failed := r.failAll(); len(failed) != 0 {
		t.Fatalf("empty failAll returned %d statuses", len(failed))
	}
	// after failing everything, late confirmations must be no-ops.
	if ris := r.confirm(ctx1, 2, 5, 3); ris != nil {
		t.Fatalf("confirmation after failAll not ignored")
	}
}

func TestReadIndexIsResetAfterRaftStateChange(t *testing.T) {
	r := newTestRaft(1, []uint64{1, 2, 3}, 10, 1, NewTestLogDB())
	r.readIndex.addRequest(3, 5, getTestSystemCtx(10001), 1)
	if len(r.readIndex.queue) != 1 || len(r.readIndex.pending) != 1 {
		t.Errorf("add request failed")
	}
	r.reset(6, true)
	if len(r.readIndex.queue) != 0 || len(r.readIndex.pending) != 0 {
		t.Errorf("readIndex not reset after raft reset")
	}
}
