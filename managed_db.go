/*
 * SPDX-FileCopyrightText: © Hypermode Inc. <hello@hypermode.com>
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

// OpenManaged returns a new DB, which allows more control over setting
// transaction timestamps, aka managed mode.
//
// This is only useful for databases built on top of Badger (like Dgraph), and
// can be ignored by most users.
func OpenManaged(opts Options) (*DB, error) {
	opts.managedTxns = true
	return Open(opts)
}

// NewTransactionAt follows the same logic as DB.NewTransaction(), but uses the
// provided read timestamp.
//
// This is only useful for databases built on top of Badger (like Dgraph), and
// can be ignored by most users.
func (db *DB) NewTransactionAt(readTs uint64, update bool) *Txn {
	if !db.opt.managedTxns {
		panic("Cannot use NewTransactionAt with managedDB=false. Use NewTransaction instead.")
	}
	txn := db.newTransaction(update, true)
	txn.readTs = readTs
	return txn
}

// NewWriteBatchAt is similar to NewWriteBatch but it allows user to set the commit timestamp.
// NewWriteBatchAt is supposed to be used only in the managed mode.
func (db *DB) NewWriteBatchAt(commitTs uint64) *WriteBatch {
	if !db.opt.managedTxns {
		panic("cannot use NewWriteBatchAt with managedDB=false. Use NewWriteBatch instead")
	}

	wb := db.newWriteBatch(true)
	wb.commitTs = commitTs
	wb.txn.commitTs = commitTs
	return wb
}
func (db *DB) NewManagedWriteBatch() *WriteBatch {
	if !db.opt.managedTxns {
		panic("cannot use NewManagedWriteBatch with managedDB=false. Use NewWriteBatch instead")
	}

	wb := db.newWriteBatch(true)
	return wb
}

// CommitAt commits the transaction, following the same logic as Commit(), but
// at the given commit timestamp. This will panic if not used with managed transactions.
//
// This is only useful for databases built on top of Badger (like Dgraph), and
// can be ignored by most users.
// CommitAt commits the transaction at the provided timestamp in managed mode.
// IMPORTANT: Route through commitAndSend so entries are CAS-prepended into db.root.
func (txn *Txn) CommitAt(commitTs uint64, callback func(error)) error {
	if !txn.db.opt.managedTxns {
		panic("Cannot use CommitAt with managedDB=false. Use Commit instead.")
	}

	// The oracle will pick this up for version stamping.
	txn.commitTs = commitTs

	// Same safety checks as Commit().
	if err := txn.commitPrecheck(); err != nil {
		if callback != nil {
			callback(err)
		}
		return err
	}

	// Debug breadcrumb: confirm we're on the CAS path and what we're sending.
	if txn.db.opt.Logger != nil {
		txn.db.opt.Logger.Infof(
			"[DEBUG:commitAt] begin ts=%d pending=%d dup=%d",
			commitTs, len(txn.pendingWrites), len(txn.duplicateWrites),
		)
	}

	// Lock-free route: stamps versions, CAS-prepends a node onto db.root,
	// and returns ret() which calls oracle.doneCommit(commitTs).
	ret, err := txn.commitAndSend()
	if err != nil {
		if callback != nil {
			callback(err)
		}
		return err
	}

	if callback == nil {
		// Synchronous commit.
		err2 := ret()
		if txn.db.opt.Logger != nil {
			//txn.db.opt.Logger.Infof("[DEBUG:commitAt] end ts=%d sync err=%v", commitTs, err2)
		}
		return err2
	}

	// Asynchronous commit with callback.
	go func(ts uint64) {
		err2 := ret()
		if txn.db.opt.Logger != nil {
			txn.db.opt.Logger.Infof("[DEBUG:commitAt] end ts=%d async err=%v", ts, err2)
		}
		callback(err2)
	}(commitTs)

	return nil
}

// SetDiscardTs sets a timestamp at or below which, any invalid or deleted
// versions can be discarded from the LSM tree, and thence from the value log to
// reclaim disk space. Can only be used with managed transactions.
func (db *DB) SetDiscardTs(ts uint64) {
	if !db.opt.managedTxns {
		panic("Cannot use SetDiscardTs with managedDB=false.")
	}
	db.orc.setDiscardTs(ts)
}
