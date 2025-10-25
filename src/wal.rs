use crate::types::*;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

#[derive(Serialize, Deserialize, Debug)]
pub enum WalRecord {
    Insert { table: String, page: PageId, slot: u16, row: Row, lsn: Lsn },
    Commit { tx: TxId, lsn: Lsn },
    Checkpoint { lsn: Lsn },
}

pub struct Wal {
    path: PathBuf,
    file: Mutex<File>,
    next_lsn: Mutex<Lsn>,
    last_checkpoint_lsn: Mutex<Lsn>,
}

impl Wal {
    pub fn open(path: PathBuf) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).read(true).open(&path)?;
        let wal = Self {
            path,
            file: Mutex::new(file),
            next_lsn: Mutex::new(1),
            last_checkpoint_lsn: Mutex::new(0),
        };
        Ok(wal)
    }

    pub fn append(&self, rec: &WalRecord) -> std::io::Result<Lsn> {
        let mut file = self.file.lock();
        let mut lsn = self.next_lsn.lock();
        
        // Create record with proper LSN
        let record_with_lsn = match rec {
            WalRecord::Insert { table, page, slot, row, .. } => {
                WalRecord::Insert {
                    table: table.clone(),
                    page: *page,
                    slot: *slot,
                    row: row.clone(),
                    lsn: *lsn,
                }
            }
            WalRecord::Commit { tx, .. } => {
                WalRecord::Commit { tx: *tx, lsn: *lsn }
            }
            WalRecord::Checkpoint { .. } => {
                WalRecord::Checkpoint { lsn: *lsn }
            }
        };
        
        let bytes = bincode::serialize(&record_with_lsn).unwrap();
        // prefix with length as u32
        let len = (bytes.len() as u32).to_le_bytes();
        file.write_all(&len)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        let ret = *lsn;
        *lsn += 1;
        Ok(ret)
    }

    pub fn checkpoint(&self) -> std::io::Result<Lsn> {
        let rec = WalRecord::Checkpoint { lsn: 0 };
        let lsn = self.append(&rec)?;
        *self.last_checkpoint_lsn.lock() = lsn;
        Ok(lsn)
    }

    pub fn get_last_checkpoint_lsn(&self) -> Lsn {
        *self.last_checkpoint_lsn.lock()
    }

    pub fn get_current_lsn(&self) -> Lsn {
        *self.next_lsn.lock()
    }

    // Replay from a specific LSN
    pub fn replay_from_lsn<F: FnMut(WalRecord)>(&self, from_lsn: Lsn, mut handler: F) -> std::io::Result<()> {
        let mut f = File::open(&self.path)?;
        f.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        let mut pos = 0usize;
        while pos + 4 <= buf.len() {
            let len = u32::from_le_bytes([buf[pos], buf[pos+1], buf[pos+2], buf[pos+3]]) as usize;
            pos += 4;
            if pos + len > buf.len() { break; }
            let rec: WalRecord = bincode::deserialize(&buf[pos..pos+len]).unwrap();
            
            // Only replay records with LSN >= from_lsn
            let rec_lsn = match &rec {
                WalRecord::Insert { lsn, .. } => *lsn,
                WalRecord::Commit { lsn, .. } => *lsn,
                WalRecord::Checkpoint { lsn } => *lsn,
            };
            
            if rec_lsn >= from_lsn {
                handler(rec);
            }
            pos += len;
        }
        Ok(())
    }

    // very simple replay reading file sequentially
    pub fn replay<F: FnMut(WalRecord)>(&self, handler: F) -> std::io::Result<()> {
        self.replay_from_lsn(0, handler)
    }

    // Truncate WAL up to a specific LSN (for cleanup after checkpoint)
    pub fn truncate_to_lsn(&self, lsn: Lsn) -> std::io::Result<()> {
        // For simplicity, we'll just mark it - in a real implementation,
        // we'd rewrite the file without old records
        *self.last_checkpoint_lsn.lock() = lsn;
        Ok(())
    }
}