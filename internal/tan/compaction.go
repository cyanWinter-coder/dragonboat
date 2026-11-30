// Copyright 2012 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.
//
// Copyright 2017-2019 Lei Ni (nilei81@gmail.com) and other contributors.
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
	"sort"

	"github.com/cockroachdb/errors/oserror"

	pb "github.com/lni/dragonboat/v4/raftpb"
)

// when compacting entries, a compaction update is written to the log to record
// the op. the compactedTo field of the index.entries and index.currEntries are
// set.
func (d *db) removeEntries(shardID uint64, replicaID uint64, index uint64) error {
	return d.remove(shardID, replicaID, index)
}

// remove drives a log compaction for the specified raft node up to the given
// index. The work is split into crash recoverable stages, each of which is
// idempotent so that retrying a compaction interrupted by a crash can never
// delete a file twice or corrupt any surviving log:
//
//  1. Stage one, the intent stage: the compaction marker is appended to the
//     WAL. Nothing is removed or even marked removable at this point, a crash
//     here simply leaves every original log and index untouched and the
//     compaction is retried on the next attempt.
//  2. Stage two, the commit stage: obsolete file numbers are computed from the
//     still intact in-memory indexes and the deletion is committed to the
//     MANIFEST. Only after the MANIFEST is synced are the in-memory indexes
//     pruned and a new readState installed, so a failure here leaves both the
//     on-disk and in-memory views pointing at the full set of surviving logs.
//  3. Stage three, the physical reclamation stage: obsolete log and index
//     files are removed by the background worker. Removing a file that no
//     longer exists is treated as success, which makes the stage safe to
//     re-enter after a crash. Any orphan left behind by a crash in this stage
//     is reclaimed on the next open via scanObsoleteFiles.
func (d *db) remove(shardID uint64, replicaID uint64, index uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Stage one: durably record the compaction intent. doWriteLocked only
	// appends to the WAL and updates in-memory indexes, it never deletes data.
	update := getCompactionUpdate(shardID, replicaID, index)
	buf := make([]byte, update.SizeUpperLimit())
	data := pb.MustMarshalTo(&update, buf)
	if err := d.doWriteLocked(update, data); err != nil {
		return err
	}
	nodeIndex := d.mu.nodeStates.getIndex(shardID, replicaID)
	nodeIndex.currEntries.setCompactedTo(index)
	nodeIndex.entries.setCompactedTo(index)
	// Stage two and (notification of) stage three.
	return d.compactionLocked(nodeIndex)
}

// compactionLocked commits the file deletions implied by the already recorded
// compaction markers to the MANIFEST and then prunes the in-memory indexes.
// It is safe to call repeatedly, including from open() while replaying
// compactedTo values persisted in index files: obsolete candidates are derived
// from the current indexes, so a committed deletion is simply observed as a
// no-op on retry.
func (d *db) compactionLocked(nodeIndex *nodeIndex) error {
	// Compute what can be removed without mutating any index. The MANIFEST
	// commit is the single durability boundary: until it succeeds, both the
	// files on disk and every in-memory index entry still describe the old,
	// fully readable view.
	obsolete, _ := nodeIndex.planCompaction()
	if len(obsolete) > 0 {
		// A single tan db can be shared by multiple raft nodes in multiplexed
		// log mode. getObsoleteExcept drops any file another node's snapshot,
		// state or entries still reference; the current node's own entries are
		// excluded from that check because they are about to be pruned.
		obsolete = d.mu.nodeStates.getObsoleteExcept(nodeIndex, obsolete)
	}
	if len(obsolete) > 0 {
		// Only prune in-memory entries up to the highest file actually being
		// deleted, so an entry whose file was kept because another node still
		// uses it is never dropped from this node's index either.
		maxObsoleteFileNum := obsolete[len(obsolete)-1]
		ve := versionEdit{
			deletedFiles: make(map[deletedFileEntry]*fileMetadata),
		}
		for _, fn := range obsolete {
			ve.deletedFiles[deletedFileEntry{fn}] = &fileMetadata{fileNum: fn}
		}
		d.mu.versions.logLock()
		if err := d.mu.versions.logAndApply(&ve, d.dataDir); err != nil {
			// The MANIFEST commit failed, no in-memory index was pruned and no
			// file was removed. The caller may retry the whole compaction and
			// the surviving logs keep their original readable view.
			return err
		}
		// The deletion is now durable in the MANIFEST, prune the in-memory
		// indexes to the same range and publish a new readState atomically.
		// Ongoing readers keep holding the previous readState and therefore
		// the previous version, which keeps the deleted files referenced
		// until those readers finish.
		nodeIndex.commitCompaction(maxObsoleteFileNum)
	}
	d.updateReadStateLocked(nil)
	d.notifyDeleteObsoleteWorker()
	return nil
}

func merge(a, b []fileNum) []fileNum {
	if len(b) == 0 {
		return a
	}

	a = append(a, b...)
	sort.Slice(a, func(i, j int) bool {
		return a[i] < a[j]
	})

	n := 0
	for i := 0; i < len(a); i++ {
		if n == 0 || a[i] != a[n-1] {
			a[n] = a[i]
			n++
		}
	}
	return a[:n]
}

func mergeFileMetas(a, b []*fileMetadata) []*fileMetadata {
	if len(b) == 0 {
		return a
	}

	a = append(a, b...)
	sort.Slice(a, func(i, j int) bool {
		return a[i].fileNum < a[j].fileNum
	})

	n := 0
	for i := 0; i < len(a); i++ {
		if n == 0 || a[i].fileNum != a[n-1].fileNum {
			a[n] = a[i]
			n++
		}
	}
	return a[:n]
}

func (d *db) scanObsoleteFiles(list []string) {
	manifestFileNum := d.mu.versions.manifestFileNum
	liveFiles := d.mu.versions.currentVersion().files

	var obsoleteTables []*fileMetadata
	var obsoleteManifests []fileNum
	// Every index file number seen on disk. An index whose log is absent (or
	// itself obsolete) is an orphan left by an interrupted compaction and must
	// be reclaimed so no index entry can address a missing file.
	indexNums := make(map[fileNum]struct{})
	logNums := make(map[fileNum]struct{})

	for _, filename := range list {
		fileType, fileNum, ok := parseFilename(d.opts.FS, filename)
		if !ok {
			continue
		}
		switch fileType {
		case fileTypeManifest:
			if fileNum == manifestFileNum {
				continue
			}
			obsoleteManifests = append(obsoleteManifests, fileNum)
		case fileTypeLog:
			logNums[fileNum] = struct{}{}
			if _, ok := liveFiles[fileNum]; ok {
				continue
			}
			// A log not referenced by the committed version is obsolete.
			obsoleteTables = append(obsoleteTables, &fileMetadata{fileNum: fileNum})
		case fileTypeIndex:
			indexNums[fileNum] = struct{}{}
		default:
			// Don't delete files we don't know about.
			continue
		}
	}
	for fn := range indexNums {
		// An index is only healthy when paired with a live log. Missing log,
		// obsolete log or a log absent from the committed version all make the
		// index an orphan that has to be removed.
		if _, live := liveFiles[fn]; live {
			if _, present := logNums[fn]; present {
				continue
			}
		}
		obsoleteTables = append(obsoleteTables, &fileMetadata{fileNum: fn})
	}
	d.mu.versions.obsoleteTables = mergeFileMetas(d.mu.versions.obsoleteTables, obsoleteTables)
	d.mu.versions.obsoleteManifests = merge(d.mu.versions.obsoleteManifests, obsoleteManifests)
}

// notifyDeleteObsoleteWorker wakes the background reclamation worker. The
// channel has capacity one, so a notification sent while one is already
// pending is coalesced rather than dropped: the pending wakeup will drain the
// full obsolete list, including entries scheduled after it was sent.
func (d *db) notifyDeleteObsoleteWorker() {
	select {
	case d.deleteObsoleteCh <- struct{}{}:
	default:
	}
}

// deleteObsoleteWorkerMain runs stage three of compactions. It drains any
// coalesced notifications and always re-checks for leftover obsolete files
// after waking, so a notification that raced with an earlier wakeup can never
// strand files scheduled by scanObsoleteFiles during startup.
func (d *db) deleteObsoleteWorkerMain() {
	for {
		select {
		case <-d.deleteobsoleteWorker.ShouldStop():
			return
		case <-d.deleteObsoleteCh:
		}
		// Coalesce any notifications that arrived while deletion was running.
		drained := true
		for drained {
			select {
			case <-d.deleteObsoleteCh:
			default:
				drained = false
			}
		}
		if err := d.deleteObsoleteFiles(); err != nil {
			panicNow(err)
		}
	}
}

// removeObsoleteFiles physically deletes the given obsolete manifests and
// tables. It performs no locking itself; callers are responsible for having
// detached the lists from the version set under d.mu.
func (d *db) removeObsoleteFiles(obsoleteManifests []fileNum,
	obsoleteTables []*fileMetadata) error {
	removeIfExists := func(filename string) error {
		if err := d.opts.FS.RemoveAll(filename); err != nil {
			if oserror.IsNotExist(err) {
				return nil
			}
			return err
		}
		return nil
	}
	for _, fn := range obsoleteManifests {
		filename := makeFilename(d.opts.FS, d.dirname, fileTypeManifest, fn)
		if err := removeIfExists(filename); err != nil {
			return err
		}
	}
	for _, meta := range obsoleteTables {
		// remove the index before the log. If we crash after removing the
		// index but before the log, open() simply rebuilds the index from the
		// surviving log. The reverse order would leave an index pointing at a
		// log that no longer exists.
		indexFilename := makeFilename(d.opts.FS, d.dirname, fileTypeIndex, meta.fileNum)
		if err := removeIfExists(indexFilename); err != nil {
			return err
		}
		filename := makeFilename(d.opts.FS, d.dirname, fileTypeLog, meta.fileNum)
		if err := removeIfExists(filename); err != nil {
			return err
		}
	}
	return nil
}

// deleteObsoleteFiles is stage three of a compaction. It physically removes
// files already marked obsolete by a durable MANIFEST edit (or orphans left
// behind by an interrupted run). Every removal is idempotent: a missing file
// is treated as success so that retrying after a crash can never fail on, or
// attempt to double delete, a file that a previous run already removed.
func (d *db) deleteObsoleteFiles() error {
	d.mu.Lock()
	obsoleteManifests := d.mu.versions.obsoleteManifests
	d.mu.versions.obsoleteManifests = nil
	obsoleteTables := d.mu.versions.obsoleteTables
	d.mu.versions.obsoleteTables = nil
	d.mu.Unlock()

	return d.removeObsoleteFiles(obsoleteManifests, obsoleteTables)
}

func (d *db) removeAll(shardID uint64, replicaID uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.removeAllLocked(shardID, replicaID, false)
}

func (d *db) importSnapshot(shardID uint64,
	replicaID uint64, ss pb.Snapshot) error {
	// TODO: need to remove the bootstrap record first
	return d.installSnapshot(shardID, replicaID, ss)
}

func (d *db) installSnapshot(shardID uint64,
	replicaID uint64, ss pb.Snapshot) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.removeAllLocked(shardID, replicaID, true); err != nil {
		return err
	}
	update := pb.Update{
		ShardID:   shardID,
		ReplicaID: replicaID,
		State: pb.State{
			Commit: ss.Index,
			Term:   ss.Term,
		},
		Snapshot: ss,
	}
	buf := make([]byte, update.SizeUpperLimit())
	data := pb.MustMarshalTo(&update, buf)
	return d.doWriteLocked(update, data)
}

func (d *db) removeAllLocked(shardID uint64, replicaID uint64, newLog bool) error {
	if newLog {
		if err := d.createNewLog(); err != nil {
			return err
		}
	}
	index := d.mu.nodeStates.getIndex(shardID, replicaID)
	index.removeAll()
	v := d.mu.versions.currentVersion()
	ve := versionEdit{
		deletedFiles: make(map[deletedFileEntry]*fileMetadata),
	}
	for fn := range v.files {
		if fn != d.mu.versions.manifestFileNum && fn != d.mu.logNum {
			ve.deletedFiles[deletedFileEntry{fn}] = &fileMetadata{fileNum: fn}
		}
	}
	d.mu.versions.logLock()
	if err := d.mu.versions.logAndApply(&ve, d.dataDir); err != nil {
		return err
	}
	d.updateReadStateLocked(nil)
	d.notifyDeleteObsoleteWorker()
	return nil
}

// when compacting entries, a compaction update is written to the log to record
// the op.
func isCompactionUpdate(update pb.Update) (uint64, bool) {
	isCompaction := update.Term == compactionFlag
	if len(update.EntriesToSave) == 0 && pb.IsEmptySnapshot(update.Snapshot) &&
		isCompaction {
		return update.Commit, true
	}
	return 0, false
}

func getCompactionUpdate(shardID uint64, replicaID uint64, index uint64) pb.Update {
	return pb.Update{
		ShardID:   shardID,
		ReplicaID: replicaID,
		State:     pb.State{Commit: index, Term: compactionFlag},
	}
}
