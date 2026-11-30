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

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/errors/oserror"
	pb "github.com/lni/dragonboat/v4/raftpb"
	"github.com/lni/goutils/syncutil"
)

// open opens the tan db located in the folder called dirname.
func open(name string, dirname string, opts *Options) (*db, error) {
	opts = opts.EnsureDefaults()
	d := &db{
		name:                 name,
		closedCh:             make(chan struct{}),
		opts:                 opts,
		dirname:              dirname,
		deleteObsoleteCh:     make(chan struct{}, 1),
		deleteobsoleteWorker: syncutil.NewStopper(),
	}
	d.mu.versions = &versionSet{}
	d.mu.nodeStates = newNodeStates()

	d.mu.Lock()
	defer d.mu.Unlock()

	var err error
	d.dataDir, err = opts.FS.OpenDir(dirname)
	if err != nil {
		return nil, err
	}
	currentName := makeFilename(opts.FS, dirname, fileTypeCurrent, 0)
	if _, err := opts.FS.Stat(currentName); oserror.IsNotExist(err) {
		// Create the DB if it did not already exist.
		plog.Infof("%s creating a new tan db", d.id())
		if err := d.mu.versions.create(dirname, opts, d.dataDir, &d.mu.Mutex); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, errors.Wrapf(err, "tan: database %q", dirname)
	} else {
		// Load the version set.
		plog.Infof("%s loading an existing tan db", d.id())
		if err := d.mu.versions.load(dirname, opts, &d.mu.Mutex); err != nil {
			return nil, err
		}
		missing, err := d.mu.versions.currentVersion().checkConsistency(dirname, opts.FS)
		if err != nil {
			return nil, err
		}
		if len(missing) > 0 {
			// The MANIFEST still lists log files that no longer exist on disk.
			// This is the tail of an interrupted compaction whose stage three
			// physical removal was cut short by a crash. Reconcile the
			// committed version by recording the missing files as deleted in a
			// new MANIFEST edit and dropping any index file that would
			// otherwise address a missing log.
			plog.Warningf("%s reconciling %d log files missing on disk: %v",
				d.id(), len(missing), missing)
			if err := d.reconcileMissingFilesLocked(missing); err != nil {
				return nil, err
			}
		}
	}

	ls, err := opts.FS.List(d.dirname)
	if err != nil {
		return nil, err
	}
	plog.Infof("%s on disk files %v", d.id(), ls)
	type fileNumAndName struct {
		num  fileNum
		name string
	}
	currentVersion := d.mu.versions.currentVersion()
	var indexFiles []fileNumAndName
	logFiles := make(map[fileNum]fileNumAndName)
	lastLogNum := fileNum(0)
	for _, filename := range ls {
		ft, fn, ok := parseFilename(opts.FS, filename)
		if !ok {
			continue
		}
		// Don't reuse any obsolete file numbers
		if d.mu.versions.nextFileNum <= fn {
			d.mu.versions.nextFileNum = fn + 1
		}

		switch ft {
		case fileTypeLog:
			if _, ok := currentVersion.files[fn]; ok {
				if fn > lastLogNum {
					lastLogNum = fn
				}
				logFiles[fn] = fileNumAndName{fn, filename}
			}
		case fileTypeLogTemp:
			fallthrough
		case fileTypeBootstrapTemp:
			fallthrough
		case fileTypeIndexTemp:
			fallthrough
		case fileTypeTemp:
			if err := opts.FS.Remove(opts.FS.PathJoin(dirname, filename)); err != nil {
				return nil, err
			}
		case fileTypeIndex:
			if _, ok := currentVersion.files[fn]; ok {
				indexFiles = append(indexFiles, fileNumAndName{fn, filename})
			}
		}
	}
	sort.Slice(indexFiles, func(i, j int) bool {
		return indexFiles[i].num < indexFiles[j].num
	})
	for _, indexFile := range indexFiles {
		// Startup recovery only accepts index ranges whose index file and
		// matching log file both exist and whose index and WAL record CRC
		// checks pass. Anything else is rejected instead of being trusted.
		if _, ok := logFiles[indexFile.num]; !ok {
			// The log is gone while the index survived. This can only be the
			// tail of an interrupted compaction; remove the orphan index so no
			// entry can ever point at a missing file.
			plog.Warningf("%s index file %s has no matching log file, removing it",
				d.id(), indexFile.name)
			indexFilename := makeFilename(opts.FS, dirname, fileTypeIndex, indexFile.num)
			if err := opts.FS.RemoveAll(indexFilename); err != nil &&
				!oserror.IsNotExist(err) {
				return nil, err
			}
			continue
		}
		if err := d.mu.nodeStates.validateIndexFile(dirname, indexFile.num, opts.FS); err != nil {
			// The index is corrupt or no longer matches the log, but the log
			// itself survived. Rebuild the index from the log data and drop
			// the rejected file. The log's own CRC checks decide how much of
			// it is trusted.
			plog.Warningf("%s index file %s failed validation, rebuilding from log: %v",
				d.id(), indexFile.name, err)
			indexFilename := makeFilename(opts.FS, dirname, fileTypeIndex, indexFile.num)
			if err := opts.FS.RemoveAll(indexFilename); err != nil &&
				!oserror.IsNotExist(err) {
				return nil, err
			}
			if err := d.rebuildLogAndIndex(indexFile.num); err != nil {
				return nil, err
			}
			delete(logFiles, indexFile.num)
			continue
		}
		if err := d.mu.nodeStates.load(dirname, indexFile.num, opts.FS); err != nil {
			return nil, err
		}
		delete(logFiles, indexFile.num)
	}
	plog.Infof("%s logFiles to rebuild: %v", d.id(), logFiles)
	plog.Infof("%s indexFiles: %v", d.id(), indexFiles)
	for _, lf := range logFiles {
		if len(indexFiles) == 0 || lf.num > indexFiles[len(indexFiles)-1].num {
			if lf.num != lastLogNum {
				plog.Panicf("more than one log file have index missing")
			}
			if err := d.rebuildLogAndIndex(lf.num); err != nil {
				return nil, err
			}
		}
	}

	if err := d.createNewLog(); err != nil {
		return nil, err
	}
	d.updateReadStateLocked(nil)

	// indexes are populated when d.mu.state.load() is called above
	for _, index := range d.mu.nodeStates.indexes {
		if index.entries.compactedTo > 0 {
			if err := d.compactionLocked(index); err != nil {
				return nil, err
			}
		}
	}

	d.deleteobsoleteWorker.RunWorker(func() {
		d.deleteObsoleteWorkerMain()
	})
	d.scanObsoleteFiles(ls)
	d.notifyDeleteObsoleteWorker()
	// Deterministically reclaim orphans left by an interrupted compaction
	// before the db is returned, rather than relying on the timing of the
	// background worker. The obsolete lists are detached while holding d.mu,
	// then the lock is released for the filesystem I/O. No other goroutine can
	// reach the db yet because open() has not returned, so dropping the lock
	// here is safe. The idempotent, missing-file tolerant removal also makes
	// any overlap with the background worker harmless.
	obsoleteManifests := d.mu.versions.obsoleteManifests
	d.mu.versions.obsoleteManifests = nil
	obsoleteTables := d.mu.versions.obsoleteTables
	d.mu.versions.obsoleteTables = nil
	d.mu.Unlock()
	if err := d.removeObsoleteFiles(obsoleteManifests, obsoleteTables); err != nil {
		d.mu.Lock()
		// Stop the background worker started above so a failed open does not
		// leak its goroutine.
		d.deleteobsoleteWorker.Stop()
		return nil, err
	}
	d.mu.Lock()
	return d, nil
}

func (d *db) id() string {
	return d.name
}

// reconcileMissingFilesLocked records log files that the MANIFEST still lists
// but that are absent from disk as deleted in a new MANIFEST version edit, and
// removes their now-orphaned index files. It runs during startup recovery
// while d.mu is held and before any node index is loaded, so no in-memory
// index entry can end up addressing one of the missing files.
func (d *db) reconcileMissingFilesLocked(missing []fileNum) error {
	ve := versionEdit{
		deletedFiles: make(map[deletedFileEntry]*fileMetadata),
	}
	for _, fn := range missing {
		ve.deletedFiles[deletedFileEntry{fn}] = &fileMetadata{fileNum: fn}
		indexFilename := makeFilename(d.opts.FS, d.dirname, fileTypeIndex, fn)
		if err := d.opts.FS.RemoveAll(indexFilename); err != nil &&
			!oserror.IsNotExist(err) {
			return err
		}
	}
	d.mu.versions.logLock()
	if err := d.mu.versions.logAndApply(&ve, d.dataDir); err != nil {
		return err
	}
	return nil
}

func (d *db) createNewLog() error {
	if d.mu.logFile != nil {
		if err := d.mu.logFile.Close(); err != nil {
			return err
		}
	}
	logNum := d.mu.versions.getNextFileNum()
	logName := makeFilename(d.opts.FS, d.dirname, fileTypeLog, logNum)
	logFile, err := d.opts.FS.Create(logName)
	if err != nil {
		return err
	}
	if err := prealloc(logFile, d.opts.MaxLogFileSize+indexBlockSize); err != nil {
		return err
	}
	if err := d.dataDir.Sync(); err != nil {
		return err
	}
	d.mu.logFile = logFile
	d.mu.logWriter = newWriter(logFile)
	d.mu.logNum = logNum
	d.mu.offset = 0
	ve := versionEdit{
		newFiles: []newFileEntry{{meta: &fileMetadata{fileNum: logNum}}},
	}
	d.mu.versions.logLock()
	return d.mu.versions.logAndApply(&ve, d.dataDir)
}

func (d *db) rebuildLogAndIndex(logNum fileNum) (err error) {
	plog.Infof("%s rebuildLogAndIndex, logNum %d", d.id(), logNum)
	f := func(u pb.Update, offset int64) bool {
		d.updateIndex(u, offset, logNum)
		return true
	}
	if err := d.readLog(indexEntry{fileNum: logNum}, f); err != nil {
		if !IsInvalidRecord(err) {
			return err
		}
		if err := d.rebuildLog(logNum); err != nil {
			return err
		}
	}
	// save to index file
	return d.mu.nodeStates.save(d.dirname, d.dataDir, logNum, d.opts.FS)
}

func (d *db) rebuildLog(logNum fileNum) (err error) {
	// it is possible to have the last log file to contain a corrupted chunk or
	// block on the tail, e.g. power got cut after partially written chunk or
	// block. for those situations, the log file itself is totally fine, we just
	// need to remove the final chunk or block.
	// in theory, we should be able to just truncate the log file to the last
	// reported offset. however, for simplicity, let's just copy the log and skip
	// the last broken chunk or block.
	fn := makeFilename(d.opts.FS, d.dirname, fileTypeLogTemp, logNum)
	ln := makeFilename(d.opts.FS, d.dirname, fileTypeLog, logNum)
	f, err := d.opts.FS.Create(fn)
	if err != nil {
		return err
	}
	defer func() {
		err = firstError(err, f.Sync())
		err = firstError(err, f.Close())
		err = firstError(err, d.opts.FS.Rename(fn, ln))
		err = firstError(err, d.dataDir.Sync())
	}()
	w := newWriter(f)
	defer func() {
		err = firstError(err, w.close())
	}()
	buf := make([]byte, defaultBufferSize)
	var herr error
	var newOffset int64
	h := func(u pb.Update, offset int64) bool {
		sz := u.SizeUpperLimit()
		if sz > len(buf) {
			buf = make([]byte, sz)
		}
		data := pb.MustMarshalTo(&u, buf)
		updatedOffset, err := w.writeRecord(data)
		if err != nil {
			herr = err
			return false
		}
		if newOffset != offset {
			plog.Panicf("offset changed, %d, %d", offset, newOffset)
		}
		newOffset = updatedOffset
		return true
	}
	if err := d.readLog(indexEntry{fileNum: logNum}, h); err != nil {
		if !IsInvalidRecord(err) {
			return err
		}
	}
	return herr
}

func (d *db) saveIndex() error {
	return d.mu.nodeStates.save(d.dirname, d.dataDir, d.mu.logNum, d.opts.FS)
}

func (d *db) close() error {
	d.deleteobsoleteWorker.Stop()
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.closed.Load(); err != nil {
		panic(err)
	}
	d.closed.Store(errors.WithStack(ErrClosed))
	close(d.closedCh)

	var err error
	err = firstError(err, d.mu.logWriter.close())
	err = firstError(err, d.saveIndex())
	// Note that versionSet.close() only closes the MANIFEST. The versions list
	// is still valid for the checks below.
	err = firstError(err, d.mu.versions.close())
	plog.Infof("%s is being closed, logNum %d", d.id(), d.mu.logNum)
	err = firstError(err, d.mu.logFile.Close())
	err = firstError(err, d.dataDir.Close())

	if err == nil {
		d.readState.val.unrefLocked()
	}
	return err
}
