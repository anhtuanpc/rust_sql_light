use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// Transaction state
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum TransactionState {
    Active,
    Committed,
    Aborted,
}

// Transaction record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub tx_id: TxId,
    pub state: TransactionState,
    pub start_lsn: Lsn,
    pub commit_lsn: Option<Lsn>,
}

impl Transaction {
    pub fn new(tx_id: TxId, start_lsn: Lsn) -> Self {
        Self {
            tx_id,
            state: TransactionState::Active,
            start_lsn,
            commit_lsn: None,
        }
    }

    pub fn commit(&mut self, commit_lsn: Lsn) {
        self.state = TransactionState::Committed;
        self.commit_lsn = Some(commit_lsn);
    }

    pub fn abort(&mut self) {
        self.state = TransactionState::Aborted;
    }
}

// Transaction Manager for MVCC
#[derive(Debug)]
pub struct TransactionManager {
    active_transactions: BTreeMap<TxId, Transaction>,
    next_tx_id: TxId,
    oldest_active_tx: TxId,
}

impl TransactionManager {
    pub fn new() -> Self {
        Self {
            active_transactions: BTreeMap::new(),
            next_tx_id: 1,
            oldest_active_tx: 1,
        }
    }

    pub fn begin_transaction(&mut self, start_lsn: Lsn) -> TxId {
        let tx_id = self.next_tx_id;
        self.next_tx_id += 1;
        
        let tx = Transaction::new(tx_id, start_lsn);
        self.active_transactions.insert(tx_id, tx);
        
        tx_id
    }

    pub fn commit_transaction(&mut self, tx_id: TxId, commit_lsn: Lsn) -> Result<(), String> {
        if let Some(tx) = self.active_transactions.get_mut(&tx_id) {
            tx.commit(commit_lsn);
            Ok(())
        } else {
            Err(format!("Transaction {} not found", tx_id))
        }
    }

    pub fn abort_transaction(&mut self, tx_id: TxId) -> Result<(), String> {
        if let Some(tx) = self.active_transactions.get_mut(&tx_id) {
            tx.abort();
            Ok(())
        } else {
            Err(format!("Transaction {} not found", tx_id))
        }
    }

    pub fn is_visible(&self, row: &Row, reader_tx_id: TxId) -> bool {
        // MVCC visibility rules:
        // 1. If row was created by reader transaction, it's visible
        if row.tx_id == reader_tx_id {
            return true;
        }

        // 2. If row is deleted, it's not visible
        if row.deleted {
            return false;
        }

        // 3. If row was created by a committed transaction, it's visible
        // For simplicity, we consider a row committed if it has no commit_ts
        // In a real implementation, we'd check if the creating transaction was committed
        // before the reader transaction started
        if row.commit_ts.is_none() {
            return true; // Assume committed for this simple implementation
        }

        // 4. If row was committed before reader started, it's visible
        if let Some(commit_ts) = row.commit_ts {
            return commit_ts < reader_tx_id;
        }

        false
    }

    pub fn cleanup_old_transactions(&mut self) {
        // Remove committed/aborted transactions that are older than oldest active
        let oldest = self.oldest_active_tx;
        self.active_transactions.retain(|&tx_id, tx| {
            tx_id >= oldest || matches!(tx.state, TransactionState::Active)
        });
        
        // Update oldest active transaction
        if let Some(&first_active) = self.active_transactions.keys().next() {
            self.oldest_active_tx = first_active;
        }
    }
}