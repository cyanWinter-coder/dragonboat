// Copyright 2017-2021 Lei Ni (nilei81@gmaij.com) and other contributors.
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

package transport

import (
	"context"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/lni/goutils/logutil"

	"github.com/lni/dragonboat/v4/internal/vfs"
	"github.com/lni/dragonboat/v4/raftio"
	pb "github.com/lni/dragonboat/v4/raftpb"
)

const (
	streamingChanLength = 4
	// snapshotChunkWindowSize is the max number of snapshot chunks that can
	// be buffered in memory by each saved snapshot transmission session. the
	// next chunk is only read from disk when there is a free slot in this
	// bounded window, how fast chunks can be sent to the receiver thus drives
	// how fast chunks are read from disk.
	snapshotChunkWindowSize = 4
)

var (
	// ErrStopped is the error returned to indicate that the connection has
	// already been stopped.
	ErrStopped = errors.New("connection stopped")
	// ErrStreamSnapshot is the error returned to indicate that snapshot
	// streaming failed.
	ErrStreamSnapshot = errors.New("stream snapshot failed")
)

// Sink is the chunk sink for receiving generated snapshot chunk.
type Sink struct {
	j *job
}

// Receive receives a snapshot chunk.
func (s *Sink) Receive(chunk pb.Chunk) (bool, bool) {
	return s.j.AddChunk(chunk)
}

// Close closes the sink processing.
func (s *Sink) Close() error {
	s.Receive(pb.Chunk{ChunkCount: pb.PoisonChunkCount})
	return nil
}

// ShardID returns the shard ID of the source node.
func (s *Sink) ShardID() uint64 {
	return s.j.shardID
}

// ToReplicaID returns the node ID of the node intended to get and handle the
// received snapshot chunk.
func (s *Sink) ToReplicaID() uint64 {
	return s.j.replicaID
}

type job struct {
	conn         raftio.ISnapshotConnection
	preSend      atomic.Value
	postSend     atomic.Value
	fs           vfs.IFS
	ctx          context.Context
	transport    raftio.ITransport
	ch           chan pb.Chunk
	completed    chan struct{}
	stopc        chan struct{}
	failed       chan struct{}
	done         chan struct{}
	deploymentID uint64
	replicaID    uint64
	shardID      uint64
	streaming    bool
}

func newJob(ctx context.Context,
	shardID uint64, replicaID uint64,
	did uint64, streaming bool, transport raftio.ITransport,
	stopc chan struct{}, fs vfs.IFS) *job {
	j := &job{
		shardID:      shardID,
		replicaID:    replicaID,
		deploymentID: did,
		streaming:    streaming,
		ctx:          ctx,
		transport:    transport,
		stopc:        stopc,
		failed:       make(chan struct{}),
		completed:    make(chan struct{}),
		done:         make(chan struct{}),
		fs:           fs,
	}
	var chsz int
	if streaming {
		chsz = streamingChanLength
	} else {
		chsz = snapshotChunkWindowSize
	}
	j.ch = make(chan pb.Chunk, chsz)
	return j
}

func (j *job) close() {
	if j.conn != nil {
		j.conn.Close()
	}
}

func (j *job) connect(addr string) error {
	conn, err := j.transport.GetSnapshotConnection(j.ctx, addr)
	if err != nil {
		plog.Errorf("failed to get a job to %s, %v", addr, err)
		return err
	}
	j.conn = conn
	return nil
}

// addSnapshot is the producer loop of a saved snapshot transmission session.
// it reads chunk data from disk and pushes them into the bounded window
// channel j.ch. as the window is bounded, the next chunk is only read from
// disk when the receiver has made enough progress to free up a window slot.
// it returns once all chunks are pushed into the window channel, or when the
// session is cancelled or no longer active.
func (j *job) addSnapshot(chunks []pb.Chunk) {
	for _, chunk := range chunks {
		if !chunk.Witness {
			data, err := loadChunkData(chunk, nil, j.fs)
			if err != nil {
				panicNow(err)
			}
			chunk.Data = data
		}
		select {
		case j.ch <- chunk:
		case <-j.done:
			return
		case <-j.stopc:
			return
		}
	}
}

func (j *job) AddChunk(chunk pb.Chunk) (bool, bool) {
	if !chunk.IsPoisonChunk() {
		plog.Debugf("%s is sending chunk %d to %s",
			logutil.ReplicaID(chunk.From), chunk.ChunkId,
			dn(chunk.ShardID, chunk.ReplicaID))
	} else {
		plog.Debugf("sending a poison chunk to %s", dn(j.shardID, j.replicaID))
	}

	select {
	case j.ch <- chunk:
		return true, false
	case <-j.completed:
		if !chunk.IsPoisonChunk() {
			plog.Panicf("more chunk received for completed job")
		}
		return true, false
	case <-j.failed:
		plog.Warningf("stream snapshot to %s failed", dn(j.shardID, j.replicaID))
		return false, false
	case <-j.done:
		return false, true
	case <-j.stopc:
		return false, true
	}
}

func (j *job) process() error {
	if j.conn == nil {
		panic("nil connection")
	}
	if j.streaming {
		err := j.streamSnapshot()
		if err != nil {
			close(j.failed)
		}
		return err
	}
	return j.sendSnapshot()
}

func (j *job) streamSnapshot() error {
	for {
		select {
		case <-j.stopc:
			plog.Warningf("stream snapshot to %s stopped", dn(j.shardID, j.replicaID))
			return ErrStopped
		case chunk, ok := <-j.ch:
			if !ok {
				return ErrStreamSnapshot
			}
			chunk.DeploymentId = j.deploymentID
			if chunk.IsPoisonChunk() {
				return ErrStreamSnapshot
			}
			if err := j.sendChunk(chunk, j.conn); err != nil {
				plog.Errorf("streaming snapshot chunk to %s failed, %v",
					dn(chunk.ShardID, chunk.ReplicaID), err)
				return err
			}
			if chunk.ChunkCount == pb.LastChunkCount {
				plog.Debugf("node %d just sent all chunks to %s",
					chunk.From, dn(chunk.ShardID, chunk.ReplicaID))
				close(j.completed)
				return nil
			}
		}
	}
}

// sendSnapshot is the consumer loop of a saved snapshot transmission session,
// it sends chunks made available in the bounded window channel j.ch to the
// remote node in their chunk id order.
func (j *job) sendSnapshot() error {
	for {
		select {
		case <-j.stopc:
			return ErrStopped
		case chunk, ok := <-j.ch:
			if !ok {
				return ErrStopped
			}
			chunk.DeploymentId = j.deploymentID
			if err := j.sendChunk(chunk, j.conn); err != nil {
				return err
			}
			if f := j.postSend.Load(); f != nil {
				f.(func(pb.Chunk))(chunk)
			}
			if chunk.IsLastChunk() {
				return nil
			}
		}
	}
}

func (j *job) sendChunk(c pb.Chunk,
	conn raftio.ISnapshotConnection) error {
	if f := j.preSend.Load(); f != nil {
		updated, shouldSend := f.(StreamChunkSendFunc)(c)
		if !shouldSend {
			plog.Debugf("chunk to %s skipped", dn(c.ShardID, c.ReplicaID))
			return errChunkSendSkipped
		}
		return conn.SendChunk(updated)
	}
	return conn.SendChunk(c)
}
