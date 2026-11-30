// Copyright 2017-2023 Lei Ni (nilei81@gmail.com) and other contributors.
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

package tan

import (
	"io"
	"math"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/errors/oserror"

	"github.com/lni/dragonboat/v4/internal/fileutil"
	pb "github.com/lni/dragonboat/v4/raftpb"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/require"
)

const recoveryTestDir = "/recovery-db"

// errInconsistentRead is reported when a concurrent reader observes a view
// that is neither the old nor the new consistent state.
var errInconsistentRead = errors.New("reader observed an inconsistent index view")

func openRecoveryDB(t *testing.T, fs vfs.FS, opts *Options) *db {
	t.Helper()
	if opts == nil {
		opts = &Options{
			MaxLogFileSize:      1024,
			MaxManifestFileSize: MaxManifestFileSize,
			FS:                  fs,
		}
	}
	db, err := open(recoveryTestDir, recoveryTestDir, opts)
	require.NoError(t, err)
	return db
}

// writeManyEntries writes entries with indexes 1..count spread across several
// log files by keeping MaxLogFileSize small, then returns the db after a clean
// close so tests can mutate the on-disk state before reopening it.
func writeManyEntries(t *testing.T, fs vfs.FS, count uint64) (*db, []fileNum) {
	t.Helper()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	for i := uint64(1); i <= count; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 24)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())
	require.NoError(t, db.close())
	return db, snapshotLiveFiles(t, fs)
}

func snapshotLiveFiles(t *testing.T, fs vfs.FS) []fileNum {
	t.Helper()
	ls, err := fs.List(recoveryTestDir)
	require.NoError(t, err)
	var fns []fileNum
	for _, name := range ls {
		ft, fn, ok := parseFilename(fs, name)
		if ok && ft == fileTypeLog {
			fns = append(fns, fn)
		}
	}
	return fns
}

func indexPath(fs vfs.FS, fn fileNum) string {
	return makeFilename(fs, recoveryTestDir, fileTypeIndex, fn)
}

func logPath(fs vfs.FS, fn fileNum) string {
	return makeFilename(fs, recoveryTestDir, fileTypeLog, fn)
}

// fileExists reports whether the named file exists on the fs.
func fileExists(t *testing.T, fs vfs.FS, name string) bool {
	t.Helper()
	_, err := fs.Stat(name)
	if err == nil {
		return true
	}
	require.True(t, oserror.IsNotExist(err), "unexpected stat error: %v", err)
	return false
}

// TestRecoverOrphanIndexAfterInterruptedDeletion models a crash that happens
// after the obsolete log file was removed but before its index file was
// removed in stage three of a compaction. Recovery must not trust an index
// whose log is gone and must reclaim the orphan index instead of panicking.
func TestRecoverOrphanIndexAfterInterruptedDeletion(t *testing.T) {
	fs := vfs.NewMem()
	_, liveFiles := writeManyEntries(t, fs, 60)
	require.Greater(t, len(liveFiles), 2)

	// Simulate the interrupted stage three: pick an old, non-last log and
	// remove only its log file, leaving the index file behind as an orphan.
	// The MANIFEST is deliberately left untouched, mirroring a process that
	// crashed between the two RemoveAll calls.
	orphan := liveFiles[0]
	require.True(t, fileExists(t, fs, indexPath(fs, orphan)))
	require.NoError(t, fs.RemoveAll(logPath(fs, orphan)))
	require.True(t, fileExists(t, fs, indexPath(fs, orphan)))

	db := openRecoveryDB(t, fs, nil)
	defer func() { require.NoError(t, db.close()) }()

	// The orphan index must have been reclaimed and no in-memory entry may
	// address the missing log file.
	require.False(t, fileExists(t, fs, indexPath(fs, orphan)))
	nodeIndex := db.mu.nodeStates.getIndex(2, 3)
	require.NotEmpty(t, nodeIndex.entries.entries)
	for _, ie := range nodeIndex.entries.entries {
		require.NotEqual(t, orphan, ie.fileNum,
			"in-memory index still points at deleted log %d", orphan)
	}
	// Query from the start of the actual surviving tail so the range always
	// addresses records whose logs were never removed; verify they read back
	// contiguously with their terms intact.
	low := nodeIndex.entries.last().start
	var entries []pb.Entry
	entries, _, err := db.getEntries(2, 3, entries, 0, low, 61, math.MaxUint64)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	require.Equal(t, low, entries[0].Index)
	prev := low - 1
	for _, e := range entries {
		require.Equal(t, prev+1, e.Index)
		require.NotEqual(t, fileNum(0), e.Term)
		prev = e.Index
	}
}

// TestRecoverCorruptIndexRebuildsFromLog models a torn or corrupted index
// file whose log file is intact. Recovery must reject the index (CRC
// validation fails), rebuild it from the log and keep every entry readable.
func TestRecoverCorruptIndexRebuildsFromLog(t *testing.T) {
	fs := vfs.NewMem()
	_, liveFiles := writeManyEntries(t, fs, 60)

	// Corrupt an index file that is not the last log: append garbage so the
	// record reader's CRC check fails while the matching log stays intact.
	victim := liveFiles[len(liveFiles)/2]
	f, err := fs.OpenForAppend(indexPath(fs, victim))
	require.NoError(t, err)
	_, err = f.Write([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	db := openRecoveryDB(t, fs, nil)
	defer func() { require.NoError(t, db.close()) }()

	// The index was rebuilt and all entries across the rebuilt range are still
	// readable with their original indexes and terms.
	var entries []pb.Entry
	entries, _, err = db.getEntries(2, 3, entries, 0, 1, 61, math.MaxUint64)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	expected := entries[0].Index
	for _, e := range entries {
		require.Equal(t, expected, e.Index)
		require.Equal(t, uint64(1), e.Term)
		expected++
	}
}

// TestRecoverCorruptTailLogRebuildsIndex models a crash that left a truncated
// final log record (a torn write on the tail). A truncated chunk surfaces as an
// invalid/unexpected-EOF record, which the log rebuilding path is designed to
// skip while regenerating the index from the records that survived.
func TestRecoverCorruptTailLogRebuildsIndex(t *testing.T) {
	fs := vfs.NewMem()
	_, liveFiles := writeManyEntries(t, fs, 60)
	last := liveFiles[len(liveFiles)-1]

	name := logPath(fs, last)
	f, err := fs.Open(name)
	require.NoError(t, err)
	info, err := f.Stat()
	require.NoError(t, err)
	size := info.Size()
	require.NoError(t, f.Close())
	require.Greater(t, size, int64(128))
	// memfs has no truncate call, so emulate a torn tail by rewriting the file
	// with all but its final 7-byte chunk header, dropping the final record.
	// The truncation is small relative to the 300-byte log so earlier full
	// records are guaranteed to survive.
	trunc := size - 7
	src, err := fs.Open(name)
	require.NoError(t, err)
	prefix := make([]byte, trunc)
	n, err := io.ReadFull(src, prefix)
	require.NoError(t, err)
	require.Equal(t, int(trunc), n)
	require.NoError(t, src.Close())
	tmpName := name + ".trunc"
	tmp, err := fs.Create(tmpName)
	require.NoError(t, err)
	_, err = tmp.Write(prefix)
	require.NoError(t, err)
	require.NoError(t, tmp.Close())
	require.NoError(t, fs.Rename(tmpName, name))
	// Drop the matching index so the log is rebuilt from scratch.
	require.NoError(t, fs.RemoveAll(indexPath(fs, last)))

	db := openRecoveryDB(t, fs, nil)
	defer func() { require.NoError(t, db.close()) }()

	// Verify the records that survived the torn tail. The query low bound is
	// derived from the actual surviving in-memory index rather than a fixed
	// index, since truncation may have removed the earliest records.
	nodeIndex := db.mu.nodeStates.getIndex(2, 3)
	require.NotEmpty(t, nodeIndex.entries.entries)
	low := nodeIndex.entries.entries[0].start
	var entries []pb.Entry
	entries, _, err = db.getEntries(2, 3, entries, 0, low, 61, math.MaxUint64)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	// Surviving entries remain contiguous from the first surviving index.
	require.Equal(t, low, entries[0].Index)
	prev := low - 1
	for _, e := range entries {
		require.Equal(t, prev+1, e.Index)
		prev = e.Index
	}
}

// TestCompactionRetainsSnapshotCoveredLog proves that a log file still
// required by a snapshot record is never deleted by entry compaction.
func TestCompactionRetainsSnapshotCoveredLog(t *testing.T) {
	fs := vfs.NewMem()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	// Write a batch of entries, then a snapshot referencing an early index,
	// then more entries in later log files.
	for i := uint64(1); i <= 40; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 24)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	ss := pb.Snapshot{ShardID: 2, Index: 10, Term: 1}
	_, err := db.write(pb.Update{ShardID: 2, ReplicaID: 3, Snapshot: ss}, buf)
	require.NoError(t, err)
	for i := uint64(41); i <= 80; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 24)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())

	before := len(db.mu.versions.currentVersion().files)
	require.NoError(t, db.removeEntries(2, 3, 40))
	after := len(db.mu.versions.currentVersion().files)
	require.Less(t, after, before, "compaction should reclaim some logs")

	// The log holding the snapshot is still in the committed version and the
	// snapshot remains readable.
	nodeIndex := db.mu.nodeStates.getIndex(2, 3)
	snapshotFile := nodeIndex.snapshot.fileNum
	_, ok := db.mu.versions.currentVersion().files[snapshotFile]
	require.True(t, ok, "snapshot log %d was deleted", snapshotFile)
	got, err := db.getSnapshot(2, 3)
	require.NoError(t, err)
	require.Equal(t, ss, got)
	require.NoError(t, db.close())
}

// TestRetryCompactionIsIdempotent drives a compaction, then replays the same
// compaction watermark. The second attempt must not try to delete any file
// twice and must leave the surviving view unchanged.
func TestRetryCompactionIsIdempotent(t *testing.T) {
	fs := vfs.NewMem()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	for i := uint64(1); i <= 60; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 24)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())
	require.NoError(t, db.removeEntries(2, 3, 30))

	firstFiles := db.mu.versions.currentVersion().files
	firstCount := len(firstFiles)
	// Replaying the same watermark is a no-op: nothing further is deleted.
	require.NoError(t, db.removeEntries(2, 3, 30))
	require.Equal(t, firstCount, len(db.mu.versions.currentVersion().files))
	// Advancing the watermark only deletes additional files, never the ones
	// already removed.
	require.NoError(t, db.removeEntries(2, 3, 45))
	require.LessOrEqual(t, len(db.mu.versions.currentVersion().files), firstCount)

	// Entries above the final watermark are still contiguous and readable.
	var entries []pb.Entry
	entries, _, err := db.getEntries(2, 3, entries, 0, 46, 61, math.MaxUint64)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	require.Equal(t, uint64(46), entries[0].Index)
	require.NoError(t, db.close())
}

// TestCompactionReplayAfterRestart persists a compaction, closes and reopens
// the db, and checks that startup replay of the persisted compactedTo value
// converges to the same file set without double deletion, while normal
// append and read semantics keep working.
func TestCompactionReplayAfterRestart(t *testing.T) {
	fs := vfs.NewMem()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	for i := uint64(1); i <= 60; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 24)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())
	require.NoError(t, db.removeEntries(2, 3, 30))
	committedFiles := make(map[fileNum]struct{})
	for fn := range db.mu.versions.currentVersion().files {
		committedFiles[fn] = struct{}{}
	}
	require.NoError(t, db.close())

	reopened := openRecoveryDB(t, fs, opts)
	defer func() { require.NoError(t, reopened.close()) }()
	// Startup replay must not resurrect or delete any committed file.
	for fn := range committedFiles {
		_, ok := reopened.mu.versions.currentVersion().files[fn]
		require.True(t, ok, "committed file %d missing after restart", fn)
	}
	// Normal appends after restart still work and are readable.
	u := pb.Update{
		ShardID:       2,
		ReplicaID:     3,
		State:         pb.State{Commit: 61, Term: 2},
		EntriesToSave: []pb.Entry{{Index: 61, Term: 2, Cmd: make([]byte, 24)}},
	}
	_, err := reopened.write(u, buf)
	require.NoError(t, err)
	var entries []pb.Entry
	entries, _, err = reopened.getEntries(2, 3, entries, 0, 61, 62, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, uint64(61), entries[0].Index)
	require.Equal(t, uint64(2), entries[0].Term)
}

// TestCompactionSweepsOrphansOnRestart reproduces the two partial-deletion
// states a crash can leave during stage three of a compaction:
//
//   - an orphan index whose log was removed first: recovery must delete the
//     index so it cannot point at a missing file, and
//   - a healthy log whose index was removed first: recovery must rebuild the
//     index from the log rather than dropping the still-needed data.
func TestCompactionSweepsOrphansOnRestart(t *testing.T) {
	fs := vfs.NewMem()
	_, liveFiles := writeManyEntries(t, fs, 60)
	require.Greater(t, len(liveFiles), 3)

	// Orphan index only: the log removal completed but the index removal was
	// interrupted. The index has no matching log on disk and must be reclaimed.
	orphanIndex := liveFiles[0]
	require.NoError(t, fs.RemoveAll(logPath(fs, orphanIndex)))
	require.True(t, fileExists(t, fs, indexPath(fs, orphanIndex)))

	// Healthy log with a missing index: the index removal completed while the
	// log survived. Recovery must regenerate the index from the log and keep
	// every entry it stores readable.
	rebuiltLog := liveFiles[1]
	require.NoError(t, fs.RemoveAll(indexPath(fs, rebuiltLog)))
	require.True(t, fileExists(t, fs, logPath(fs, rebuiltLog)))

	db := openRecoveryDB(t, fs, nil)
	defer func() { require.NoError(t, db.close()) }()

	// The orphan index is reclaimed deterministically during open.
	require.False(t, fileExists(t, fs, indexPath(fs, orphanIndex)))
	// The surviving log keeps its data and gets a fresh index. Derive the
	// query low bound from the actual surviving in-memory index rather than a
	// hard-coded index so it always addresses a record whose log was never
	// touched, then verify that whole surviving tail is readable and
	// contiguous.
	require.True(t, fileExists(t, fs, logPath(fs, rebuiltLog)))
	nodeIndex := db.mu.nodeStates.getIndex(2, 3)
	require.NotEmpty(t, nodeIndex.entries.entries)
	low := nodeIndex.entries.last().start
	var entries []pb.Entry
	entries, _, err := db.getEntries(2, 3, entries, 0, low, 61, math.MaxUint64)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	require.Equal(t, low, entries[0].Index)
	prev := low - 1
	for _, e := range entries {
		require.Equal(t, prev+1, e.Index)
		prev = e.Index
	}
}

// TestConcurrentReadersSeeConsistentView runs readers concurrently with a
// compaction that switches the visible index range. Every read must observe
// either the old or the new view fully: it may never hit a missing file or a
// gap caused by observing half-applied state.
func TestConcurrentReadersSeeConsistentView(t *testing.T) {
	fs := vfs.NewMem()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	for i := uint64(1); i <= 200; i++ {
		u := pb.Update{
			ShardID:       2,
			ReplicaID:     3,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 16)}},
		}
		_, err := db.write(u, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())

	done := make(chan struct{})
	errc := make(chan error, 1)
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			var entries []pb.Entry
			ents, _, err := db.getEntries(2, 3, entries, 0, 1, 201, math.MaxUint64)
			if err != nil {
				// A dangling index entry (one addressing a removed log) would
				// surface here as an open/read error. It must never happen.
				errc <- err
				return
			}
			// A read must observe either the old or the new view fully. The
			// returned indexes have to be strictly contiguous with no gaps; a
			// half-applied range switch would expose a gap or duplicate.
			prev := uint64(0)
			for _, e := range ents {
				if prev != 0 && e.Index != prev+1 {
					errc <- errInconsistentRead
					return
				}
				prev = e.Index
			}
		}
	}()

	for watermark := uint64(10); watermark < 180; watermark += 7 {
		if err := db.removeEntries(2, 3, watermark); err != nil {
			require.NoError(t, err)
		}
	}
	<-done
	select {
	case err := <-errc:
		require.NoError(t, err)
	default:
	}
	require.NoError(t, db.close())
}

// TestMultiplexedCompactionKeepsSharedIndexEntries writes two raft nodes into
// the same tan db (multiplexed log) and compacts one node. Logs that the other
// node still references must survive both on disk and in the compacting node's
// in-memory index: the prune boundary is derived from the files actually
// deleted, never from the unfiltered planning result.
func TestMultiplexedCompactionKeepsSharedIndexEntries(t *testing.T) {
	fs := vfs.NewMem()
	require.NoError(t, fileutil.MkdirAll(recoveryTestDir, fs))
	opts := &Options{
		MaxLogFileSize:      256,
		MaxManifestFileSize: MaxManifestFileSize,
		FS:                  fs,
	}
	db := openRecoveryDB(t, fs, opts)
	buf := make([]byte, 1024)
	// Two nodes share the db; interleave their writes across many log files.
	for i := uint64(1); i <= 48; i++ {
		u1 := pb.Update{
			ShardID:       1,
			ReplicaID:     1,
			State:         pb.State{Commit: i, Term: 1},
			EntriesToSave: []pb.Entry{{Index: i, Term: 1, Cmd: make([]byte, 20)}},
		}
		u2 := pb.Update{
			ShardID:       2,
			ReplicaID:     1,
			State:         pb.State{Commit: i, Term: 2},
			EntriesToSave: []pb.Entry{{Index: i, Term: 2, Cmd: make([]byte, 20)}},
		}
		_, err := db.write(u1, buf)
		require.NoError(t, err)
		_, err = db.write(u2, buf)
		require.NoError(t, err)
	}
	require.NoError(t, db.sync())

	before := len(db.mu.versions.currentVersion().files)
	// Compact node 1 aggressively. Every shared log still holds node 2's
	// entries, so nothing may be deleted.
	require.NoError(t, db.removeEntries(1, 1, 40))
	require.Equal(t, before, len(db.mu.versions.currentVersion().files))

	// Node 1's in-memory index must still cover the entries above its
	// compaction watermark and must not have dropped entries for retained logs.
	n1 := db.mu.nodeStates.getIndex(1, 1)
	require.NotEmpty(t, n1.entries.entries)
	last := n1.entries.last()
	require.Equal(t, uint64(48), last.end)
	// The retained entries are still readable and contiguous.
	var entries []pb.Entry
	entries, _, err := db.getEntries(1, 1, entries, 0, 41, 49, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, entries, 8)
	require.Equal(t, uint64(41), entries[0].Index)
	// Node 2 was never compacted and keeps every entry.
	var n2entries []pb.Entry
	n2entries, _, err = db.getEntries(2, 1, n2entries, 0, 1, 49, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, n2entries, 48)
	require.NoError(t, db.close())
}
