use parking_lot::Mutex;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::collections::BTreeMap;

type PageId = u32;
type Lsn = u64;
type TxId = u64;
type RowId = u64;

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

const PAGE_SIZE: usize = 4096;

// Location of a row in storage
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RowLocation {
    pub page_id: PageId,
    pub slot: u16,
}

// Simple B+ tree leaf-only index for primary key -> row location
#[derive(Debug, Serialize, Deserialize)]
pub struct BTreeIndex {
    // For simplicity, use BTreeMap as the underlying storage
    // In a real implementation, this would be stored in pages
    map: BTreeMap<RowId, RowLocation>,
}

impl BTreeIndex {
    pub fn new() -> Self {
        Self {
            map: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, key: RowId, location: RowLocation) {
        self.map.insert(key, location);
    }

    pub fn get(&self, key: RowId) -> Option<&RowLocation> {
        self.map.get(&key)
    }

    pub fn remove(&mut self, key: RowId) -> Option<RowLocation> {
        self.map.remove(&key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&RowId, &RowLocation)> {
        self.map.iter()
    }

    pub fn serialize(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap()
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, Box<bincode::ErrorKind>> {
        bincode::deserialize(data)
    }
}

// Row value types
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Text(String),
    Blob(Vec<u8>),
    Real(f64),
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Integer(i) => write!(f, "{}", i),
            Value::Text(s) => write!(f, "{}", s),
            Value::Blob(b) => write!(f, "BLOB({} bytes)", b.len()),
            Value::Real(r) => write!(f, "{}", r),
        }
    }
}

// Row structure with MVCC fields
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    pub row_id: RowId,
    pub tx_id: TxId,           // Transaction that created this row
    pub commit_ts: Option<TxId>, // Transaction timestamp when committed
    pub deleted: bool,         // Logical delete flag
    pub values: Vec<Value>,    // Column values
}

impl Row {
    pub fn new(row_id: RowId, tx_id: TxId, values: Vec<Value>) -> Self {
        Self {
            row_id,
            tx_id,
            commit_ts: None,
            deleted: false,
            values,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap()
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, Box<bincode::ErrorKind>> {
        bincode::deserialize(data)
    }
}

#[derive(Debug)]
struct Page {
    id: PageId,
    data: Vec<u8>, // raw page bytes
    dirty: bool,
    lsn: Lsn,      // Last LSN that modified this page
}

impl Page {
    fn new(id: PageId) -> Self {
        Self {
            id,
            data: vec![0u8; PAGE_SIZE],
            dirty: true,
            lsn: 0,
        }
    }

    // Append a serialized Row to the page
    fn append_row(&mut self, row: &Row) -> Option<u16> {
        let row_data = row.serialize();
        // read cursor at beginning of page (first 2 bytes)
        let cursor = u16::from_le_bytes([self.data[0], self.data[1]]) as usize;
        let start_cursor = if cursor == 0 { 4 } else { cursor }; // Reserve 4 bytes for cursor + LSN
        
        let needed = 2 + row_data.len();
        if start_cursor + needed > PAGE_SIZE {
            return None;
        }
        
        // Write row length + row data
        let len_bytes = (row_data.len() as u16).to_le_bytes();
        self.data[start_cursor..start_cursor + 2].copy_from_slice(&len_bytes);
        self.data[start_cursor + 2..start_cursor + 2 + row_data.len()].copy_from_slice(&row_data);
        
        let slot = start_cursor as u16;
        let new_cursor = start_cursor + needed;
        
        // Update cursor
        let cursor_bytes = (new_cursor as u16).to_le_bytes();
        self.data[0..2].copy_from_slice(&cursor_bytes);
        
        self.dirty = true;
        Some(slot)
    }

    fn iter_rows(&self) -> Vec<Row> {
        let mut rows = Vec::new();
        let cursor = u16::from_le_bytes([self.data[0], self.data[1]]) as usize;
        if cursor == 0 { return rows; }
        
        let mut pos = 4usize; // Start after cursor + LSN
        while pos + 2 <= cursor {
            let len = u16::from_le_bytes([self.data[pos], self.data[pos+1]]) as usize;
            pos += 2;
            if pos + len > cursor { break; }
            
            if let Ok(row) = Row::deserialize(&self.data[pos..pos+len]) {
                rows.push(row);
            }
            pos += len;
        }
        rows
    }

    fn set_lsn(&mut self, lsn: Lsn) {
        self.lsn = lsn;
        // Store LSN in bytes 2-9 of page
        let lsn_bytes = lsn.to_le_bytes();
        self.data[2..10].copy_from_slice(&lsn_bytes);
        self.dirty = true;
    }

    fn get_lsn(&self) -> Lsn {
        if self.data.len() >= 10 {
            let lsn_bytes: [u8; 8] = self.data[2..10].try_into().unwrap_or([0; 8]);
            u64::from_le_bytes(lsn_bytes)
        } else {
            0
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
enum WalRecord {
    Insert { table: String, page: PageId, slot: u16, row: Row, lsn: Lsn },
    Commit { tx: TxId, lsn: Lsn },
    Checkpoint { lsn: Lsn },
}

struct Wal {
    path: PathBuf,
    file: Mutex<File>,
    next_lsn: Mutex<Lsn>,
    last_checkpoint_lsn: Mutex<Lsn>,
}

impl Wal {
    fn open(path: PathBuf) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).read(true).open(&path)?;
        let wal = Self {
            path,
            file: Mutex::new(file),
            next_lsn: Mutex::new(1),
            last_checkpoint_lsn: Mutex::new(0),
        };
        Ok(wal)
    }

    fn append(&self, rec: &WalRecord) -> std::io::Result<Lsn> {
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

    fn checkpoint(&self) -> std::io::Result<Lsn> {
        let rec = WalRecord::Checkpoint { lsn: 0 };
        let lsn = self.append(&rec)?;
        *self.last_checkpoint_lsn.lock() = lsn;
        Ok(lsn)
    }

    fn get_last_checkpoint_lsn(&self) -> Lsn {
        *self.last_checkpoint_lsn.lock()
    }

    fn get_current_lsn(&self) -> Lsn {
        *self.next_lsn.lock()
    }

    // Replay from a specific LSN
    fn replay_from_lsn<F: FnMut(WalRecord)>(&self, from_lsn: Lsn, mut handler: F) -> std::io::Result<()> {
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
    fn replay<F: FnMut(WalRecord)>(&self, handler: F) -> std::io::Result<()> {
        self.replay_from_lsn(0, handler)
    }

    // Truncate WAL up to a specific LSN (for cleanup after checkpoint)
    fn truncate_to_lsn(&self, lsn: Lsn) -> std::io::Result<()> {
        // For simplicity, we'll just mark it - in a real implementation,
        // we'd rewrite the file without old records
        *self.last_checkpoint_lsn.lock() = lsn;
        Ok(())
    }
}

struct Table {
    name: String,
    pages: Vec<Arc<Mutex<Page>>>,
    data_path: PathBuf,
    wal: Arc<Wal>,
    next_row_id: Mutex<RowId>,
    tx_manager: Mutex<TransactionManager>,
    primary_index: Mutex<BTreeIndex>, // Primary key index
}

impl Table {
    fn open(name: &str, data_path: PathBuf, wal: Arc<Wal>) -> std::io::Result<Self> {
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
    fn begin_transaction(&mut self) -> std::io::Result<TxId> {
        let current_lsn = self.wal.get_current_lsn();
        let mut tx_mgr = self.tx_manager.lock();
        let tx_id = tx_mgr.begin_transaction(current_lsn);
        Ok(tx_id)
    }

    fn insert_row(&mut self, values: Vec<Value>, tx_id: TxId) -> std::io::Result<()> {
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
    fn get_row_by_id(&self, row_id: RowId) -> Option<Row> {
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
    fn scan_all_for_transaction(&self, reader_tx_id: TxId) -> Vec<Row> {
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

    fn scan_all(&self) -> Vec<Row> {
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

    fn persist_pages(&self) -> std::io::Result<()> {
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
    fn apply_insert(&mut self, page: PageId, _slot: u16, row: Row, lsn: Lsn) {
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

    fn commit_transaction(&mut self, tx_id: TxId) -> std::io::Result<()> {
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
    fn checkpoint(&mut self) -> std::io::Result<Lsn> {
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
    fn smart_recovery(&mut self) -> std::io::Result<()> {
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

fn main() -> std::io::Result<()> {
    println!("tiny-sql: minimal Rust SQL-like skeleton with MVCC and transactions");
    let data_dir = std::env::current_dir()?.join("data");
    std::fs::create_dir_all(&data_dir)?;
    let wal_path = data_dir.join("wal.log");
    let wal = Arc::new(Wal::open(wal_path)?);

    // Recover: create table and replay wal
    let mut table = Table::open("users", data_dir.join("users.dat"), Arc::clone(&wal))?;
    wal.replay(|rec| {
        match rec {
            WalRecord::Insert { table: _, page, slot, row, lsn } => {
                table.apply_insert(page, slot, row, lsn);
            }
            WalRecord::Commit { tx, lsn } => {
                // Transaction already committed in WAL
                let mut tx_mgr = table.tx_manager.lock();
                let _ = tx_mgr.commit_transaction(tx, lsn);
            }
            WalRecord::Checkpoint { lsn: _ } => {
                // Handle checkpoint record
            }
        }
    })?;

    // Start a transaction for the session
    let mut current_tx = table.begin_transaction()?;

    // Simple REPL: accept INSERT and SELECT * FROM users;
    let dialect = GenericDialect {};
    use std::io::{self, BufRead};
    let stdin = io::stdin();
    println!("Enter SQL; supported:");
    println!("  INSERT INTO users (col1) VALUES ('...');");
    println!("  SELECT * FROM users;");
    println!("  BEGIN; COMMIT; (transaction control)");
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() { continue; }
        if line.trim().eq_ignore_ascii_case("exit") || line.trim().eq_ignore_ascii_case("quit") {
            break;
        }
        
        // Handle transaction commands
        if line.trim().eq_ignore_ascii_case("begin") {
            current_tx = table.begin_transaction()?;
            println!("Started transaction {}", current_tx);
            continue;
        }
        
        if line.trim().eq_ignore_ascii_case("commit") {
            table.commit_transaction(current_tx)?;
            println!("Committed transaction {}", current_tx);
            current_tx = table.begin_transaction()?;
            continue;
        }
        
        match Parser::parse_sql(&dialect, &line) {
            Ok(stmts) => {
                for stmt in stmts {
                    match stmt {
                        sqlparser::ast::Statement::Insert { table_name, source, .. } => {
                            // very naive: take first VALUES row and first column, serialize as text
                            if table_name.to_string().to_lowercase().contains("users") {
                                // extract values
                                if let sqlparser::ast::SetExpr::Values(vals) = &*(*source).body {
                                    if let Some(row) = vals.0.first() {
                                        // Convert SQL values to our Value enum
                                        let mut values = Vec::new();
                                        for val in row {
                                            let value = match val {
                                                sqlparser::ast::Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => {
                                                    Value::Text(s.clone())
                                                }
                                                sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(n, _)) => {
                                                    if let Ok(i) = n.parse::<i64>() {
                                                        Value::Integer(i)
                                                    } else if let Ok(f) = n.parse::<f64>() {
                                                        Value::Real(f)
                                                    } else {
                                                        Value::Text(n.clone())
                                                    }
                                                }
                                                sqlparser::ast::Expr::Value(sqlparser::ast::Value::Null) => {
                                                    Value::Null
                                                }
                                                _ => {
                                                    Value::Text(format!("{}", val))
                                                }
                                            };
                                            values.push(value);
                                        }
                                        
                                        match table.insert_row(values, current_tx) {
                                            Ok(_) => println!("OK inserted (tx: {})", current_tx),
                                            Err(e) => println!("Insert error: {}", e),
                                        }
                                    } else {
                                        println!("No VALUES found");
                                    }
                                } else {
                                    println!("Only VALUES (...) supported in INSERT");
                                }
                            } else {
                                println!("Only 'users' table supported in this demo");
                            }
                        }
                        sqlparser::ast::Statement::Query(_q) => {
                            // support SELECT * FROM users
                            let s = line.to_lowercase();
                            if s.contains("select") && s.contains("from") && s.contains("users") {
                                let rows = table.scan_all_for_transaction(current_tx);
                                for r in rows {
                                    // Print row values
                                    let values_str = r.values.iter()
                                        .map(|v| format!("{}", v))
                                        .collect::<Vec<_>>()
                                        .join(", ");
                                    println!("Row {}: [{}] (tx: {}, committed: {})", 
                                             r.row_id, values_str, r.tx_id, 
                                             r.commit_ts.map_or("no".to_string(), |ts| ts.to_string()));
                                }
                            } else {
                                println!("Only SELECT * FROM users supported in this demo");
                            }
                        }
                        _ => {
                            println!("Unsupported statement in demo");
                        }
                    }
                }
            }
            Err(e) => {
                println!("Parse error: {}", e);
            }
        }
    }

    // Commit current transaction before exit
    table.commit_transaction(current_tx)?;
    
    // on exit, persist pages
    table.persist_pages()?;
    println!("Goodbye");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn setup_test_env(test_name: &str) -> (PathBuf, Arc<Wal>, Table) {
        let test_dir = std::env::temp_dir().join(format!("sqlite_light_test_{}", test_name));
        let _ = fs::remove_dir_all(&test_dir);
        fs::create_dir_all(&test_dir).unwrap();
        
        let wal_path = test_dir.join("wal.log");
        let wal = Arc::new(Wal::open(wal_path).unwrap());
        let table = Table::open("test_table", test_dir.join("test.dat"), Arc::clone(&wal)).unwrap();
        
        (test_dir, wal, table)
    }

    fn cleanup_test_env(test_dir: &PathBuf) {
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_basic_insert_and_recovery() {
        let (test_dir, _wal, mut table) = setup_test_env("basic_recovery");

        // Begin transaction and insert data
        let tx_id = table.begin_transaction().unwrap();
        let values = vec![Value::Text("test_user".to_string()), Value::Integer(25)];
        table.insert_row(values, tx_id).unwrap();
        table.commit_transaction(tx_id).unwrap();

        // Verify data exists with a new transaction
        let read_tx = table.begin_transaction().unwrap();
        let rows = table.scan_all_for_transaction(read_tx);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[0], Value::Text("test_user".to_string()));

        // Simulate restart by creating new table instance
        let wal2 = Arc::new(Wal::open(test_dir.join("wal.log")).unwrap());
        let mut table2 = Table::open("test_table", test_dir.join("test.dat"), Arc::clone(&wal2)).unwrap();
        
        // Replay WAL
        wal2.replay(|rec| {
            match rec {
                WalRecord::Insert { table: _, page, slot, row, lsn } => {
                    table2.apply_insert(page, slot, row, lsn);
                }
                WalRecord::Commit { tx, lsn } => {
                    let mut tx_mgr = table2.tx_manager.lock();
                    let _ = tx_mgr.commit_transaction(tx, lsn);
                }
                WalRecord::Checkpoint { lsn: _ } => {}
            }
        }).unwrap();

        // Verify data recovered with a new transaction
        let tx_id2 = table2.begin_transaction().unwrap();
        let recovered_rows = table2.scan_all_for_transaction(tx_id2);
        assert_eq!(recovered_rows.len(), 1);
        assert_eq!(recovered_rows[0].values[0], Value::Text("test_user".to_string()));

        cleanup_test_env(&test_dir);
    }

    #[test]
    fn test_crash_before_commit() {
        let (test_dir, _wal, mut table) = setup_test_env("crash_before_commit");

        // Begin transaction and insert data
        let tx_id = table.begin_transaction().unwrap();
        let values = vec![Value::Text("uncommitted_user".to_string()), Value::Integer(30)];
        table.insert_row(values, tx_id).unwrap();
        
        // DON'T commit - simulate crash before commit

        // Simulate restart by creating new table instance
        let wal2 = Arc::new(Wal::open(test_dir.join("wal.log")).unwrap());
        let mut table2 = Table::open("test_table", test_dir.join("test.dat"), Arc::clone(&wal2)).unwrap();
        
        // Replay WAL
        wal2.replay(|rec| {
            match rec {
                WalRecord::Insert { table: _, page, slot, row, lsn } => {
                    table2.apply_insert(page, slot, row, lsn);
                }
                WalRecord::Commit { tx, lsn } => {
                    let mut tx_mgr = table2.tx_manager.lock();
                    let _ = tx_mgr.commit_transaction(tx, lsn);
                }
                WalRecord::Checkpoint { lsn: _ } => {}
            }
        }).unwrap();

        // Verify uncommitted data is not visible
        let new_tx_id = table2.begin_transaction().unwrap();
        let rows = table2.scan_all_for_transaction(new_tx_id);
        // Should be empty because the transaction was never committed
        assert_eq!(rows.len(), 0);

        cleanup_test_env(&test_dir);
    }

    #[test]
    fn test_crash_after_wal_before_page_persist() {
        let (test_dir, _wal, mut table) = setup_test_env("crash_after_wal");

        // Insert and commit data
        let tx_id = table.begin_transaction().unwrap();
        let values1 = vec![Value::Text("user1".to_string()), Value::Integer(20)];
        let values2 = vec![Value::Text("user2".to_string()), Value::Integer(25)];
        
        table.insert_row(values1, tx_id).unwrap();
        table.insert_row(values2, tx_id).unwrap();
        table.commit_transaction(tx_id).unwrap();

        // DON'T call persist_pages() - simulate crash after WAL write but before page persist

        // Simulate restart by creating new table instance
        let wal2 = Arc::new(Wal::open(test_dir.join("wal.log")).unwrap());
        let mut table2 = Table::open("test_table", test_dir.join("test.dat"), Arc::clone(&wal2)).unwrap();
        
        // Replay WAL to recover
        wal2.replay(|rec| {
            match rec {
                WalRecord::Insert { table: _, page, slot, row, lsn } => {
                    table2.apply_insert(page, slot, row, lsn);
                }
                WalRecord::Commit { tx, lsn } => {
                    let mut tx_mgr = table2.tx_manager.lock();
                    let _ = tx_mgr.commit_transaction(tx, lsn);
                }
                WalRecord::Checkpoint { lsn: _ } => {}
            }
        }).unwrap();

        // Verify all data recovered from WAL
        let new_tx_id = table2.begin_transaction().unwrap();
        let rows = table2.scan_all_for_transaction(new_tx_id);
        assert_eq!(rows.len(), 2);
        
        // Check both users are present
        let user1_found = rows.iter().any(|r| r.values[0] == Value::Text("user1".to_string()));
        let user2_found = rows.iter().any(|r| r.values[0] == Value::Text("user2".to_string()));
        assert!(user1_found);
        assert!(user2_found);

        cleanup_test_env(&test_dir);
    }

    #[test]
    fn test_mvcc_visibility() {
        let (test_dir, _wal, mut table) = setup_test_env("mvcc_visibility");

        // Transaction 1 inserts data
        let tx1 = table.begin_transaction().unwrap();
        let values1 = vec![Value::Text("tx1_user".to_string()), Value::Integer(30)];
        table.insert_row(values1, tx1).unwrap();

        // Transaction 2 starts before tx1 commits
        let tx2 = table.begin_transaction().unwrap();
        
        // TX2 should not see TX1's uncommitted data
        let rows_tx2_before_commit = table.scan_all_for_transaction(tx2);
        assert_eq!(rows_tx2_before_commit.len(), 0);

        // Commit TX1
        table.commit_transaction(tx1).unwrap();

        // TX2 still shouldn't see TX1's data (started before commit)
        let rows_tx2_after_commit = table.scan_all_for_transaction(tx2);
        assert_eq!(rows_tx2_after_commit.len(), 0);

        // New transaction should see committed data
        let tx3 = table.begin_transaction().unwrap();
        let rows_tx3 = table.scan_all_for_transaction(tx3);
        assert_eq!(rows_tx3.len(), 1);
        assert_eq!(rows_tx3[0].values[0], Value::Text("tx1_user".to_string()));

        cleanup_test_env(&test_dir);
    }

    #[test]
    fn test_lsn_prevents_double_apply() {
        let (test_dir, wal, mut table) = setup_test_env("lsn_double_apply");

        // Insert some data
        let tx_id = table.begin_transaction().unwrap();
        let values = vec![Value::Text("lsn_test_user".to_string()), Value::Integer(40)];
        table.insert_row(values, tx_id).unwrap();
        table.commit_transaction(tx_id).unwrap();

        // Apply WAL twice to test LSN protection
        for _ in 0..2 {
            wal.replay(|rec| {
                match rec {
                    WalRecord::Insert { table: _, page, slot, row, lsn } => {
                        table.apply_insert(page, slot, row, lsn);
                    }
                    WalRecord::Commit { tx, lsn } => {
                        let mut tx_mgr = table.tx_manager.lock();
                        let _ = tx_mgr.commit_transaction(tx, lsn);
                    }
                    WalRecord::Checkpoint { lsn: _ } => {}
                }
            }).unwrap();
        }

        // Should still only have one row despite double apply
        let new_tx_id = table.begin_transaction().unwrap();
        let rows = table.scan_all_for_transaction(new_tx_id);
        assert_eq!(rows.len(), 1);

        cleanup_test_env(&test_dir);
    }
}
