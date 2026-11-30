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
	"github.com/lni/dragonboat/v4/raftpb"
)

type readStatus struct {
	confirmed map[uint64]struct{}
	ctx       raftpb.SystemCtx
	index     uint64
	from      uint64
	// term is the raft term in which the ReadIndex request was accepted by
	// the leader. a confirmation is only valid when it is delivered in the
	// same term. any leadership change invalidates the request as the leader
	// can no longer prove it still holds the leadership.
	term uint64
}

// readIndex is the struct that implements the ReadIndex protocol described in
// section 6.4 (with the idea in section 6.4.1 excluded) of Diego Ongaro's PhD
// thesis.
type readIndex struct {
	pending map[raftpb.SystemCtx]*readStatus
	queue   []raftpb.SystemCtx
}

func newReadIndex() *readIndex {
	return &readIndex{
		pending: make(map[raftpb.SystemCtx]*readStatus),
		queue:   make([]raftpb.SystemCtx, 0),
	}
}

func (r *readIndex) addRequest(index uint64, term uint64,
	ctx raftpb.SystemCtx, from uint64) {
	if _, ok := r.pending[ctx]; ok {
		return
	}
	// index is the committed value of the shard, it should never move
	// backward, check it here
	if len(r.queue) > 0 {
		p, ok := r.pending[r.peepCtx()]
		if !ok {
			panic("inconsistent pending and queue")
		}
		if index < p.index {
			plog.Panicf("index moved backward in readIndex, %d:%d",
				index, p.index)
		}
	}
	r.queue = append(r.queue, ctx)
	r.pending[ctx] = &readStatus{
		index:     index,
		from:      from,
		ctx:       ctx,
		term:      term,
		confirmed: make(map[uint64]struct{}),
	}
}

func (r *readIndex) hasPendingRequest() bool {
	return len(r.queue) > 0
}

func (r *readIndex) peepCtx() raftpb.SystemCtx {
	return r.queue[len(r.queue)-1]
}

// removeRequest drops a canceled or expired request from the queue so it no
// longer blocks later requests from being confirmed.
func (r *readIndex) removeRequest(ctx raftpb.SystemCtx) bool {
	if _, ok := r.pending[ctx]; !ok {
		return false
	}
	delete(r.pending, ctx)
	for i, pctx := range r.queue {
		if pctx == ctx {
			r.queue = append(r.queue[:i], r.queue[i+1:]...)
			return true
		}
	}
	panic("inconsistent pending and queue")
}

// failAll returns and removes every pending request. it is invoked when the
// leadership changes, waiters must not be confirmed by a leader that has
// lost its leadership.
func (r *readIndex) failAll() []*readStatus {
	cs := make([]*readStatus, 0, len(r.queue))
	for _, ctx := range r.queue {
		s, ok := r.pending[ctx]
		if !ok {
			panic("inconsistent pending and queue content")
		}
		cs = append(cs, s)
	}
	r.queue = r.queue[:0]
	r.pending = make(map[raftpb.SystemCtx]*readStatus)
	return cs
}

// confirm records a leadership confirmation for the request identified by ctx.
// confirmations delivered in a different term than the one the request was
// proposed in are rejected, and repeated confirmations from the same remote
// can never advance the same request twice. the returned slice only contains
// requests that reach quorum for the first time, already confirmed requests
// are reported as nil to make duplicate responses idempotent.
func (r *readIndex) confirm(ctx raftpb.SystemCtx,
	from uint64, term uint64, quorum int) []*readStatus {
	p, ok := r.pending[ctx]
	if !ok {
		return nil
	}
	if p.term != term {
		// stale confirmation delivered after a leadership change, the
		// request has either failed or is tracked by the new term.
		return nil
	}
	if _, ok := p.confirmed[from]; ok {
		// duplicate heartbeat response, don't count it twice
		return nil
	}
	p.confirmed[from] = struct{}{}
	if len(p.confirmed)+1 < quorum {
		return nil
	}
	done := 0
	cs := []*readStatus{}
	for _, pctx := range r.queue {
		done++
		s, ok := r.pending[pctx]
		if !ok {
			panic("inconsistent pending and queue content")
		}
		cs = append(cs, s)
		if pctx == ctx {
			for _, v := range cs {
				if v.index > s.index {
					panic("v.index > s.index is unexpected")
				}
				// re-write the index for extra safety.
				// we don't know what we don't know.
				v.index = s.index
			}
			r.queue = r.queue[done:]
			for _, v := range cs {
				delete(r.pending, v.ctx)
			}
			if len(r.queue) != len(r.pending) {
				panic("inconsistent length")
			}
			return cs
		}
	}
	return nil
}
