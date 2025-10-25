use crate::types::*;
use crate::page::Page;
use crate::wal::{Wal, WalRecord};
use crate::index::BTreeIndex;
use crate::transaction::TransactionManager;
use parking_lot::Mutex;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

pub struct Table {
    pub name: String,
    pub pages: Vec<Arc<Mutex<Page>>>,
    pub data_path: PathBuf,
    pub wal: Arc<Wal>,
    pub next_row_id: Mutex<RowId>,
    pub tx_manager: Mutex<TransactionManager>,
    pub primary_index: Mutex<BTreeIndex>, // Primary key index
}

impl Table {
    pub fn open(name: &str, data_path: PathBuf, wal: Arc<Wal>) -> std::io::Result<Self> {
        // load pages from data file if exists; for simplicity, we allocate empty pages
        let mut pages = Vec::new();
        // Start with one page
        pages.push(Arc::new(Mutex::new(Page::new(0))));
        Ok(Self { 
            name: name.to_owned(), 
            pages, 
            data_path, 
            wal,
            next_row_id: Mutex::new(1),
            tx_manager: Mutex::new(TransactionManager::new()),
            primary_index: Mutex::new(BTreeIndex::new()),
        })
    }

    // Begin a new transaction
    pub fn begin_transaction(&mut self) -> std::io::Result<TxId> {
        let current_lsn = self.wal.get_current_lsn();
        let mut tx_mgr = self.tx_manager.lock();
        let tx_id = tx_mgr.begin_transaction(current_lsn);
        Ok(tx_id)
    }

    pub fn insert_row(&mut self, values: Vec<Value>, tx_id: TxId) -> std::io::Result<()> {
        // Create new row
        let row_id = {
            let mut next_id = self.next_row_id.lock();
            let id = *next_id;
            *next_id += 1;
            id
        };
        
        let row = Row::new(row_id, tx_id, values);
        
        // try append to last page
        let last = Arc::clone(self.pages.last().unwrap());

        // perform append while holding the page lock, but drop the lock before writing WAL
        let (appended, page_id, slot) = {
            let mut pg = last.lock();
            if let Some(slot) = pg.append_row(&row) {
                (true, pg.id, slot)
            } else {
                (false, 0u32, 0u16)
            }
        };

        if appended {
            // Update index
            {
                let mut index = self.primary_index.lock();
                index.insert(row_id, RowLocation { page_id, slot });
            }
            
            // write WAL after the page lock was dropped
            let rec = WalRecord::Insert {
                table: self.name.clone(),
                page: page_id,
                slot,
                row: row.clone(),
                lsn: 0,
            };
            let lsn = self.wal.append(&rec)?;
            
            // Update page LSN
            let mut pg = last.lock();
            pg.set_lsn(lsn);
            
            return Ok(());
        } else {
            // allocate new page
            let pid = self.pages.len() as PageId;
            let newp = Arc::new(Mutex::new(Page::new(pid)));
            let slot = newp.lock().append_row(&row).expect("should fit empty page");
            self.pages.push(Arc::clone(&newp));
            
            // Update index
            {
                let mut index = self.primary_index.lock();
                index.insert(row_id, RowLocation { page_id: pid, slot });
            }
            
            let rec = WalRecord::Insert {
                table: self.name.clone(),
                page: pid,
                slot,
                row: row.clone(),
                lsn: 0,
            };
            let lsn = self.wal.append(&rec)?;
            
            // Update page LSN
            let mut pg = newp.lock();
            pg.set_lsn(lsn);
            
            Ok(())
        }
    }

    // Get row by primary key using index
    pub fn get_row_by_id(&self, row_id: RowId) -> Option<Row> {
        let index = self.primary_index.lock();
        if let Some(location) = index.get(row_id) {
            if let Some(page) = self.pages.get(location.page_id as usize) {
                let pg = page.lock();
                // For simplicity, scan all rows in the page to find the one with matching row_id
                for row in pg.iter_rows() {
                    if row.row_id == row_id && !row.deleted {
                        return Some(row);
                    }
                }
            }
        }
        None
    }

    // Scan all rows visible to a specific transaction
    pub fn scan_all_for_transaction(&self, reader_tx_id: TxId) -> Vec<Row> {
        let tx_mgr = self.tx_manager.lock();
        let mut ret = Vec::new();
        for p in &self.pages {
            let pg = p.lock();
            for r in pg.iter_rows() {
                if tx_mgr.is_visible(&r, reader_tx_id) {
                    ret.push(r);
                }
            }
        }
        ret
    }

    pub fn scan_all(&self) -> Vec<Row> {
        let mut ret = Vec::new();
        for p in &self.pages {
            let pg = p.lock();
            for r in pg.iter_rows() {
                // Only return committed, non-deleted rows for now
                if !r.deleted {
                    ret.push(r);
                }
            }
        }
        ret
    }

    pub fn persist_pages(&self) -> std::io::Result<()> {
        let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(&self.data_path)?;
        for p in &self.pages {
            let pg = p.lock();
            f.write_all(&pg.data)?;
        }
        f.sync_all()?;
        
        // Also persist index
        let index_path = self.data_path.with_extension("idx");
        let mut index_file = OpenOptions::new().create(true).write(true).truncate(true).open(&index_path)?;
        let index = self.primary_index.lock();
        let index_data = index.serialize();
        index_file.write_all(&index_data)?;
        index_file.sync_all()?;
        
        Ok(())
    }

    // apply WAL insert (used in recovery)
    pub fn apply_insert(&mut self, page: PageId, _slot: u16, row: Row, lsn: Lsn) {
        // ensure page exists
        while (page as usize) >= self.pages.len() {
            let pid = self.pages.len() as PageId;
            self.pages.push(Arc::new(Mutex::new(Page::new(pid))));
        }
        let p = Arc::clone(&self.pages[page as usize]);
        
        // Check if we should apply this record (avoid double-apply)
        {
            let pg = p.lock();
            if pg.get_lsn() >= lsn {
                return; // Already applied
            }
        }
        
        // Apply the insert and update LSN
        let actual_slot = {
            let mut pg = p.lock();
            let slot = pg.append_row(&row);
            pg.set_lsn(lsn);
            slot
        };
        
        // Update index
        if let Some(slot) = actual_slot {
            let mut index = self.primary_index.lock();
            index.insert(row.row_id, RowLocation { page_id: page, slot });
        }
        
        // Update next_row_id if needed
        {
            let mut next_id = self.next_row_id.lock();
            if row.row_id >= *next_id {
                *next_id = row.row_id + 1;
            }
        }
    }

    pub fn commit_transaction(&mut self, tx_id: TxId) -> std::io::Result<()> {
        let rec = WalRecord::Commit { tx: tx_id, lsn: 0 };
        let lsn = self.wal.append(&rec)?;
        
        // Mark transaction as committed in transaction manager
        {
            let mut tx_mgr = self.tx_manager.lock();
            let _ = tx_mgr.commit_transaction(tx_id, lsn);
            
            // Update commit timestamp for all rows created by this transaction
            for page in &self.pages {
                let mut pg = page.lock();
                // This is inefficient - in a real implementation, we'd maintain
                // a transaction-to-rows mapping
                let _data = &mut pg.data; // Just to indicate we'd modify this
                // For simplicity, we skip this complex update
                // In practice, you'd need to parse and update row data
            }
        }
        
        Ok(())
    }

    // Perform a checkpoint - flush all dirty pages and create checkpoint record
    pub fn checkpoint(&mut self) -> std::io::Result<Lsn> {
        // Persist all pages first
        self.persist_pages()?;
        
        // Write checkpoint record to WAL
        let checkpoint_lsn = self.wal.checkpoint()?;
        
        // Mark all pages as clean
        for page in &self.pages {
            let mut pg = page.lock();
            pg.dirty = false;
        }
        
        // Cleanup old transactions
        {
            let mut tx_mgr = self.tx_manager.lock();
            tx_mgr.cleanup_old_transactions();
        }
        
        Ok(checkpoint_lsn)
    }

    // Smart recovery that uses checkpoints
    pub fn smart_recovery(&mut self) -> std::io::Result<()> {
        let last_checkpoint = self.wal.get_last_checkpoint_lsn();
        println!("Starting recovery from checkpoint LSN: {}", last_checkpoint);
        
        // Collect WAL records first, then apply them
        let mut records = Vec::new();
        self.wal.replay_from_lsn(last_checkpoint, |rec| {
            records.push(rec);
        })?;
        
        // Apply collected records
        for rec in records {
            match rec {
                WalRecord::Insert { table: _, page, slot, row, lsn } => {
                    self.apply_insert(page, slot, row, lsn);
                }
                WalRecord::Commit { tx, lsn } => {
                    // Restore transaction state
                    let mut tx_mgr = self.tx_manager.lock();
                    let _ = tx_mgr.commit_transaction(tx, lsn);
                }
                WalRecord::Checkpoint { lsn: _ } => {
                    // Already at checkpoint, nothing to do
                }
            }
        }
        
        Ok(())
    }
}