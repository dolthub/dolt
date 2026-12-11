// Copyright 2026 Dolthub, Inc.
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

// Package rowjournal implements an in-memory journal of transactions and of the rows they lock and write. It is what
// gives a server row-level locking: it hands out transaction IDs, knows which transactions are running and which
// have committed, and for every row that a running or recently committed transaction has touched, records who holds
// which lock on it and who changed it.
//
// The journal does not store table data. Transactions still read from their own snapshot of the database and write
// to their own working root. The journal decides who may write a row and tells a transaction when a row it wants has
// been changed by a transaction it cannot see.
//
// The state of a Journal is the result of applying a sequence of Records, and every change to that state is made by
// appending a Record. Today the records are applied to in-memory indexes and then dropped. The same sequence can
// later be written to disk.
package rowjournal

import (
	"bytes"
	"container/heap"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/dolthub/dolt/go/store/hash"
)

// DefaultEscalationThreshold is the number of rows of one table that a transaction can lock before its locks on them
// are replaced by a lock on the table.
const DefaultEscalationThreshold = 10000

// DefaultDeadlockTimeout is how long a lock request waits before checking a second time whether it is part of a
// deadlock. It checks a first time when it starts waiting.
const DefaultDeadlockTimeout = time.Second

// Journal is an in-memory journal of transactions, row locks and row writes, shared by every session of a server. It
// is safe for concurrent use.
type Journal struct {
	// mu guards every field below, and every relation, entry and Txn field the journal owns. It is held only for
	// in-memory work, never while a lock request waits.
	mu sync.Mutex
	// nextTxn is the next transaction ID to hand out.
	nextTxn TxnID
	// active is the transactions in progress.
	active map[TxnID]*Txn
	// retired is the committed transactions whose writes some snapshot may not see yet.
	retired txnHeap
	// relations is the state of every table that has an entry.
	relations map[RelationKey]*relation
	// nextWaiterSeq numbers waiting lock requests in arrival order.
	nextWaiterSeq uint64
	// deadlockTimeout is how long a lock request waits before checking for a deadlock a second time.
	deadlockTimeout time.Duration
	// escalationThreshold is the number of rows of one table that a transaction can lock before its locks on them
	// are replaced by a lock on the table. Zero never replaces them.
	escalationThreshold int
	// sink, when set, receives every record appended.
	sink RecordSink
}

// NewJournal returns an empty Journal.
func NewJournal() *Journal {
	return &Journal{
		nextTxn:             1,
		active:              make(map[TxnID]*Txn),
		relations:           make(map[RelationKey]*relation),
		deadlockTimeout:     DefaultDeadlockTimeout,
		escalationThreshold: DefaultEscalationThreshold,
	}
}

// SetEscalationThreshold sets the number of rows of one table that a transaction can lock before its locks on them
// are replaced by a lock on the table as a whole, which happens only if no other transaction is in the way. Zero
// keeps every row lock.
func (j *Journal) SetEscalationThreshold(rows int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.escalationThreshold = rows
}

// SetDeadlockTimeout sets how long a lock request waits before checking a second time whether it is part of a
// deadlock.
func (j *Journal) SetDeadlockTimeout(d time.Duration) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.deadlockTimeout = d
}

// SetRecordSink sets the sink that receives every record appended from now on. A nil sink receives nothing.
func (j *Journal) SetRecordSink(sink RecordSink) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sink = sink
}

// Begin registers a new transaction for the session given, assigns it the next transaction ID, and takes its
// snapshot.
func (j *Journal) Begin(sessionID uint32) *Txn {
	j.mu.Lock()
	defer j.mu.Unlock()

	id := j.nextTxn
	snapshot := Snapshot{
		OldestRunning: id,
		NextTxn:       id + 1,
	}

	if len(j.active) > 0 {
		snapshot.Running = make([]TxnID, 0, len(j.active))
		for running := range j.active {
			snapshot.Running = append(snapshot.Running, running)
		}

		sort.Slice(snapshot.Running, func(a, b int) bool { return snapshot.Running[a] < snapshot.Running[b] })
		snapshot.OldestRunning = snapshot.Running[0]
	}

	startTime := time.Now()
	if j.sink != nil {
		j.sink.Append(TxnBeginRecord{
			Txn:       id,
			SessionID: sessionID,
			StartTime: startTime,
			Snapshot:  snapshot,
		})
	}

	j.nextTxn = id + 1
	txn := &Txn{
		journal:   j,
		id:        id,
		sessionID: sessionID,
		startTime: startTime,
		snapshot:  snapshot,
	}
	j.active[id] = txn
	return txn
}

// Commit marks the transaction as committed and releases its locks. Its writes stay in the journal until every
// snapshot can see them. Commit does nothing if the transaction already ended.
func (j *Journal) Commit(txn *Txn) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if txn.status != TxnInProgress {
		return
	}

	if j.sink != nil {
		j.sink.Append(TxnCommitRecord{Txn: txn.id})
	}

	j.endTxn(txn, TxnCommitted)
	j.pruneIfPossible()
}

// Abort marks the transaction as aborted, discards its writes and releases its locks. Abort does nothing if the
// transaction already ended.
func (j *Journal) Abort(txn *Txn) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if txn.status != TxnInProgress {
		return
	}

	if j.sink != nil {
		j.sink.Append(TxnAbortRecord{Txn: txn.id})
	}

	j.endTxn(txn, TxnAborted)
	j.pruneIfPossible()
}

// SavepointBegin opens a savepoint in the transaction and returns its level. Locks and writes made from now on belong
// to that level until the savepoint is released or rolled back.
func (j *Journal) SavepointBegin(txn *Txn) (uint16, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if txn.status != TxnInProgress {
		return 0, ErrTxnNotInProgress
	}

	if txn.level == math.MaxUint16 {
		return 0, fmt.Errorf("rowjournal: transaction %d exceeded maximum savepoint depth", txn.id)
	}

	level := txn.level + 1
	if j.sink != nil {
		j.sink.Append(SavepointBeginRecord{Txn: txn.id, Level: level})
	}

	txn.level = level
	return level, nil
}

// SavepointRelease closes the savepoint at |level| and every savepoint opened after it. The locks and writes they
// made are kept, and now belong to the level below.
func (j *Journal) SavepointRelease(txn *Txn, level uint16) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if err := checkSavepoint(txn, level); err != nil {
		return err
	}

	if j.sink != nil {
		j.sink.Append(SavepointReleaseRecord{Txn: txn.id, Level: level})
	}

	j.releaseLevel(txn, level)
	return nil
}

// SavepointRollback discards the writes and releases the locks made since the savepoint at |level| was opened. A lock
// that was strengthened since then goes back to the mode it had. The savepoint itself stays open, and savepoints
// opened after it are closed.
func (j *Journal) SavepointRollback(txn *Txn, level uint16) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if err := checkSavepoint(txn, level); err != nil {
		return err
	}

	if j.sink != nil {
		j.sink.Append(SavepointRollbackRecord{Txn: txn.id, Level: level})
	}

	j.undoLevel(txn, level)
	txn.level = level
	return nil
}

func checkSavepoint(txn *Txn, level uint16) error {
	if txn.status != TxnInProgress {
		return ErrTxnNotInProgress
	}

	if level == 0 || level > txn.level {
		return fmt.Errorf("rowjournal: transaction %d has no savepoint at level %d", txn.id, level)
	}

	return nil
}

// RecordRefUpdate appends a record of a version control operation's change to a ref. |txn| may be nil for a change
// made outside any transaction.
func (j *Journal) RecordRefUpdate(txn *Txn, rec RefUpdateRecord) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if txn != nil {
		rec.Txn = txn.id
	}

	j.append(rec, memo{txn: txn})
}

// RecordSchemaChange appends a record of a DDL statement's change to a table. |txn| may be nil for a change made
// outside any transaction.
func (j *Journal) RecordSchemaChange(txn *Txn, rec SchemaChangeRecord) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if txn != nil {
		rec.Txn = txn.id
	}

	j.append(rec, memo{txn: txn})
}

// memo carries what the caller of append has already looked up, to save apply from looking it up again by
// identifier. A zero memo is always valid.
type memo struct {
	txn   *Txn
	entry *entry
	// compare orders the keys of the relation that the record is about.
	compare KeyCompare
}

// append adds a record to the journal: it hands the record to the sink and applies it to the in-memory state. Every
// change to the journal's durable state goes through here or an equivalent typed fast path. Requires j.mu.
func (j *Journal) append(rec Record, m memo) {
	if j.sink != nil {
		j.sink.Append(rec)
	}

	txn := m.txn
	if txn == nil && rec.TxnID() != 0 {
		txn = j.active[rec.TxnID()]
	}

	switch r := rec.(type) {
	case TxnBeginRecord:
		j.nextTxn = r.Txn + 1
		j.active[r.Txn] = &Txn{
			journal:   j,
			id:        r.Txn,
			sessionID: r.SessionID,
			startTime: r.StartTime,
			snapshot:  r.Snapshot,
		}
	case TxnCommitRecord:
		j.endTxn(txn, TxnCommitted)
	case TxnAbortRecord:
		j.endTxn(txn, TxnAborted)
	case SavepointBeginRecord:
		txn.level = r.Level
	case SavepointReleaseRecord:
		j.releaseLevel(txn, r.Level)
	case SavepointRollbackRecord:
		j.undoLevel(txn, r.Level)
		txn.level = r.Level
	case RowLockRecord:
		e := m.entry
		if e == nil {
			e = j.relations[r.Relation].entryFor(r.Target, true)
		}

		j.addLocker(e, locker{txn: txn, level: r.Level, mode: r.Mode})
	case RowWriteRecord:
		e := m.entry
		if e == nil {
			e = j.relations[r.Relation].entryFor(r.Target, true)
		}

		j.addWrite(txn, e, write{
			txn:         txn,
			level:       r.Level,
			statement:   r.Statement,
			op:          r.Op,
			keysChanged: r.KeysChanged,
			successor:   r.Successor,
			value:       r.Value,
		})
	case EscalateRecord:
		j.escalate(txn, j.relations[r.Relation], r.Mode)
	case KeyFormatChangeRecord:
		j.changeKeyFormat(j.relations[r.Relation], m.compare, r.KeyFormat)
	case RefUpdateRecord:
		switch {
		case r.Branch == "":
		case r.Kind == RefDelete:
			j.dropBranch(r.Database, r.Branch)
		case r.Kind == RefRename && r.NewBranch != "":
			j.renameBranch(r.Database, r.Branch, r.NewBranch)
		}
	case SchemaChangeRecord:
		// Recorded for the sink only. Nothing in the journal's state depends on these yet.
	case PruneRecord:
		j.prune(r.Horizon)
	default:
		panic(fmt.Sprintf("rowjournal: unknown record type %T", rec))
	}
}

// relationFor returns the relation for |key|, creating it if it does not exist, with rows identified by keys of the
// format given. A request that is for the table as a whole, as |wholeTable| says, carries no keys, and leaves the
// format of an existing relation's keys alone. If the relation's key format differs and a concurrent commit already
// changed the table, the request is refused without disturbing the relation's current entries or waiters. Requires j.mu.
func (j *Journal) relationFor(txn *Txn, key RelationKey, compare KeyCompare, keyFormat hash.Hash, mode LockMode, wholeTable, forInsert bool) (*relation, LockResult) {
	rel, ok := j.relations[key]
	if !ok {
		if compare == nil {
			compare = bytes.Compare
		}

		rel = newRelation(key, compare, keyFormat)
		j.relations[key] = rel
		return rel, LockGranted
	}

	if wholeTable || rel.keyFormat == keyFormat {
		return rel, LockGranted
	}

	// If a concurrent transaction already changed the table (for instance via DDL), this transaction's snapshot
	// predates the new key format and cannot lock or write rows of the table anyway. Reject it without clobbering
	// the live relation's key format or aborting current waiters.
	if res := concurrentChange(txn, rel.table, mode, forInsert); res != LockGranted {
		return nil, res
	}

	// If the relation was created by a whole-table lock with no row entries yet, adopt the key format directly.
	if rel.keyFormat.IsEmpty() && rel.rows.Len() == 0 {
		if compare == nil {
			compare = bytes.Compare
		}

		rel.setKeyFormat(compare, keyFormat)
		return rel, LockGranted
	}

	j.append(KeyFormatChangeRecord{Relation: key, KeyFormat: keyFormat}, memo{compare: compare})
	return rel, LockGranted
}

// changeKeyFormat turns every lock and write on a row of the relation into one on its table as a whole, and leaves
// the relation with an empty index of rows whose keys have the format given. Requires j.mu.
func (j *Journal) changeKeyFormat(rel *relation, compare KeyCompare, keyFormat hash.Hash) {
	type txnLevel struct {
		txn   *Txn
		level uint16
	}
	mergedLockers := make(map[txnLevel]LockMode)
	rel.rows.Ascend(func(e *entry) bool {
		for _, l := range e.lockers {
			k := txnLevel{txn: l.txn, level: l.level}
			if l.mode > mergedLockers[k] {
				mergedLockers[k] = l.mode
			}
		}

		for _, w := range e.writes {
			rel.table.writes = append(rel.table.writes, w)
			w.txn.touch(rel.table)
		}

		clear(e.lockers)
		clear(e.writes)
		e.lockers = nil
		e.writes = nil
		e.removed = true

		// Requests waiting for the row find it gone when they wake, and give up.
		e.signalWaiters()
		return true
	})

	for k, mode := range mergedLockers {
		rel.table.lockers = append(rel.table.lockers, locker{txn: k.txn, level: k.level, mode: mode})
		k.txn.touch(rel.table)
	}

	clear(rel.rowLocks)
	if compare == nil {
		compare = bytes.Compare
	}

	rel.setKeyFormat(compare, keyFormat)
}

// addLocker records a lock on an entry. Requires j.mu.
func (j *Journal) addLocker(e *entry, l locker) {
	e.lockers = append(e.lockers, l)
	l.txn.touch(e)
	if e.isTable {
		return
	}

	counts := e.rel.rowLocks[l.txn]
	if counts == nil {
		counts = new([numLockModes]int)
		e.rel.rowLocks[l.txn] = counts
	}

	counts[l.mode]++
}

// addWrite records a write on an entry. Requires j.mu.
func (j *Journal) addWrite(txn *Txn, e *entry, w write) {
	e.writes = append(e.writes, w)
	txn.touch(e)
	txn.wrote = true
}

// removeLockers releases the locks that |txn| took on |e| at |minLevel| or deeper, and returns whether there were
// any. Requires j.mu.
func (j *Journal) removeLockers(e *entry, txn *Txn, minLevel uint16) bool {
	kept := e.lockers[:0]
	removed := false
	for _, l := range e.lockers {
		if l.txn != txn || l.level < minLevel {
			kept = append(kept, l)
			continue
		}

		removed = true
		if e.isTable {
			continue
		}

		counts := e.rel.rowLocks[txn]
		counts[l.mode]--
		if *counts == ([numLockModes]int{}) {
			delete(e.rel.rowLocks, txn)
		}
	}

	clear(e.lockers[len(kept):])
	e.lockers = kept
	return removed
}

// removeWrites discards the writes that |txn| made to |e| at |minLevel| or deeper. Requires j.mu.
func (j *Journal) removeWrites(e *entry, txn *Txn, minLevel uint16) {
	kept := e.writes[:0]
	for _, w := range e.writes {
		if w.txn != txn || w.level < minLevel {
			kept = append(kept, w)
		}
	}

	clear(e.writes[len(kept):])
	e.writes = kept
}

// removeIfEmpty drops an entry that nothing refers to any more, and its relation if that was its last entry.
// Requires j.mu.
func (j *Journal) removeIfEmpty(e *entry) {
	if e.removed || !e.isEmpty() {
		return
	}

	rel := e.rel
	if !e.isTable {
		rel.rows.Delete(e)
		e.removed = true
	}

	if rel.isEmpty() && j.relations[rel.key] == rel {
		delete(j.relations, rel.key)
	}
}

// release drops the locks, and when |dropWrites| is set the writes, that |txn| made at |minLevel| or deeper, and
// wakes every request that may have been waiting for them. Requires j.mu.
func (j *Journal) release(txn *Txn, minLevel uint16, dropWrites bool) {
	if len(txn.touched) == 0 {
		return
	}

	// Avoid allocating a relations map for the common case where a transaction touches only one relation.
	var singleRel *relation
	var singleTableUnlocked bool
	var relations map[*relation]bool

	for e := range txn.touched {
		if e.removed {
			continue
		}

		unlocked := j.removeLockers(e, txn, minLevel)
		if dropWrites {
			j.removeWrites(e, txn, minLevel)
		}

		e.signalWaiters()
		tableUnlocked := e.isTable && unlocked
		if relations != nil {
			relations[e.rel] = relations[e.rel] || tableUnlocked
		} else if singleRel == nil || singleRel == e.rel {
			singleRel = e.rel
			singleTableUnlocked = singleTableUnlocked || tableUnlocked
		} else {
			relations = make(map[*relation]bool, 4)
			relations[singleRel] = singleTableUnlocked
			relations[e.rel] = tableUnlocked
		}
	}

	if relations != nil {
		for rel, tableUnlocked := range relations {
			signalRelationWaiters(rel, tableUnlocked)
		}
	} else if singleRel != nil {
		signalRelationWaiters(singleRel, singleTableUnlocked)
	}

	for e := range txn.touched {
		j.removeIfEmpty(e)
		if e.removed || (e.isTable && e.isEmpty()) {
			delete(txn.touched, e)
		}
	}
}

func signalRelationWaiters(rel *relation, tableUnlocked bool) {
	if !tableUnlocked {
		// Requests for the table as a whole wait for every row lock in the relation.
		rel.table.signalWaiters()
		return
	}

	for w := range rel.waiters {
		w.signal()
	}
}

// endTxn finishes a transaction. Requires j.mu.
func (j *Journal) endTxn(txn *Txn, status TxnStatus) {
	txn.status = status
	j.release(txn, 0, status == TxnAborted)
	delete(j.active, txn.id)

	// Wake the transaction's own waiting requests, so that they notice it has ended.
	for w := range txn.waits {
		w.signal()
	}

	if status == TxnCommitted && txn.wrote {
		heap.Push(&j.retired, txn)
	} else {
		txn.touched = nil
	}
}

// undoLevel discards what |txn| did at |level| or deeper. Requires j.mu.
func (j *Journal) undoLevel(txn *Txn, level uint16) {
	j.release(txn, level, true)
}

// releaseLevel moves what |txn| did at |level| or deeper to the level below. Requires j.mu.
func (j *Journal) releaseLevel(txn *Txn, level uint16) {
	for e := range txn.touched {
		for i := range e.lockers {
			if e.lockers[i].txn == txn && e.lockers[i].level >= level {
				e.lockers[i].level = level - 1
			}
		}

		for i := range e.writes {
			if e.writes[i].txn == txn && e.writes[i].level >= level {
				e.writes[i].level = level - 1
			}
		}
	}

	txn.level = level - 1
}

// escalateIfLarge replaces the locks that |txn| holds on rows of |rel| with a lock on the table as a whole, if it holds
// enough of them and the lock on the table can be had without waiting. Requires j.mu.
func (j *Journal) escalateIfLarge(txn *Txn, rel *relation) {
	counts := rel.rowLocks[txn]
	if j.escalationThreshold <= 0 || counts == nil {
		return
	}

	total := 0
	strongest := LockNone
	for mode, n := range counts {
		total += n
		if n > 0 {
			strongest = LockMode(mode)
		}
	}

	// Trying is not free, so it is done once each time the count passes a multiple of the threshold.
	if total == 0 || total%j.escalationThreshold != 0 {
		return
	}

	if j.isBlocked(txn, rel.table, strongest, math.MaxUint64) {
		// Another transaction is working in the table. Its rows stay locked one by one.
		return
	}

	j.append(EscalateRecord{Txn: txn.id, Relation: rel.key, Mode: strongest}, memo{txn: txn})
}

// escalate replaces the locks and writes of |txn| on rows of |rel| with a lock, and a write if there were any, on the
// table as a whole. Requires j.mu.
func (j *Journal) escalate(txn *Txn, rel *relation, mode LockMode) {
	// Determine the shallowest savepoint level among the row locks and row writes being replaced so that if all of
	// them belong to an active savepoint, rolling back that savepoint releases the escalated table lock and write.
	minLockLevel := uint16(math.MaxUint16)
	minWriteLevel := uint16(math.MaxUint16)
	wrote := false
	for e := range txn.touched {
		if e.rel != rel || e.isTable || e.removed {
			continue
		}

		for _, l := range e.lockers {
			if l.txn == txn && l.level < minLockLevel {
				minLockLevel = l.level
			}
		}

		for _, w := range e.writes {
			if w.txn == txn {
				wrote = true
				if w.level < minWriteLevel {
					minWriteLevel = w.level
				}
			}
		}
	}

	if minLockLevel == math.MaxUint16 {
		minLockLevel = 0
	}

	// Add the table lock before removing row locks so that the relation is never without anything to keep it in the
	// journal. Replace any weaker lock at the same level left by an earlier escalation.
	kept := rel.table.lockers[:0]
	for _, l := range rel.table.lockers {
		if l.txn != txn || l.level != minLockLevel || l.mode > mode {
			kept = append(kept, l)
		}
	}

	clear(rel.table.lockers[len(kept):])
	rel.table.lockers = append(kept, locker{txn: txn, level: minLockLevel, mode: mode})
	txn.touch(rel.table)

	for e := range txn.touched {
		if e.rel != rel || e.isTable || e.removed {
			continue
		}

		j.removeLockers(e, txn, 0)
		j.removeWrites(e, txn, 0)

		// Requests waiting for the row wait for the table's lock from here on.
		e.signalWaiters()
		j.removeIfEmpty(e)
		delete(txn.touched, e)
	}

	if wrote && !hasTableWriteAtOrBelow(txn, rel, minWriteLevel) {
		j.addTableWrite(txn, rel, minWriteLevel)
	}
}

// addTableWrite records that |txn| changed rows of |rel| without saying which. Requires j.mu.
func (j *Journal) addTableWrite(txn *Txn, rel *relation, level uint16) {
	rel.table.writes = append(rel.table.writes, write{txn: txn, level: level, op: WriteUpdate, keysChanged: true})
	txn.touch(rel.table)
	txn.wrote = true
}

// hasTableWrite returns whether |txn| has recorded a change to rows of |rel| without saying which. Requires j.mu.
func hasTableWrite(txn *Txn, rel *relation) bool {
	return hasTableWriteAtOrBelow(txn, rel, math.MaxUint16)
}

// hasTableWriteAtOrBelow returns whether |txn| has a table write on |rel| at |maxLevel| or shallower. Requires j.mu.
func hasTableWriteAtOrBelow(txn *Txn, rel *relation, maxLevel uint16) bool {
	for _, w := range rel.table.writes {
		if w.txn == txn && w.level <= maxLevel {
			return true
		}
	}

	return false
}

// dropBranch discards everything the journal holds for the tables of a branch. Requests waiting for a lock there
// give up. Requires j.mu.
func (j *Journal) dropBranch(database, branch string) {
	for key, rel := range j.relations {
		if key.Database != database || key.Branch != branch {
			continue
		}

		drop := func(e *entry) bool {
			clear(e.lockers)
			clear(e.writes)
			e.lockers = nil
			e.writes = nil
			e.removed = true
			e.signalWaiters()
			return true
		}
		drop(rel.table)
		rel.rows.Ascend(drop)
		delete(j.relations, key)
	}
}

// renameBranch moves everything the journal holds for the tables of a branch to the branch's new name, replacing
// whatever it held under that name. Requires j.mu.
func (j *Journal) renameBranch(database, branch, newBranch string) {
	if branch == newBranch {
		return
	}

	j.dropBranch(database, newBranch)
	var moved []*relation
	for key, rel := range j.relations {
		if key.Database != database || key.Branch != branch {
			continue
		}

		delete(j.relations, key)
		moved = append(moved, rel)
	}

	for _, rel := range moved {
		rel.key.Branch = newBranch
		j.relations[rel.key] = rel
	}
}

// horizon returns the transaction ID below which every committed transaction is visible to every snapshot that exists
// or can still be taken. Requires j.mu.
func (j *Journal) horizon() TxnID {
	horizon := j.nextTxn
	for _, txn := range j.active {
		if txn.snapshot.OldestRunning < horizon {
			horizon = txn.snapshot.OldestRunning
		}
	}

	return horizon
}

// pruneIfPossible appends a prune record if there are committed writes that every snapshot can now see. Requires
// j.mu.
func (j *Journal) pruneIfPossible() {
	if len(j.retired) == 0 {
		return
	}

	horizon := j.horizon()
	if j.retired[0].id < horizon {
		if j.sink != nil {
			j.sink.Append(PruneRecord{Horizon: horizon})
		}

		j.prune(horizon)
	}
}

// prune discards the writes of committed transactions with IDs below |horizon|. Requires j.mu.
func (j *Journal) prune(horizon TxnID) {
	for len(j.retired) > 0 && j.retired[0].id < horizon {
		txn := heap.Pop(&j.retired).(*Txn)
		for e := range txn.touched {
			if e.removed {
				continue
			}

			j.removeWrites(e, txn, 0)
			j.removeIfEmpty(e)
		}

		txn.touched = nil
	}
}
