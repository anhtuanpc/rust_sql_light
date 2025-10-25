use serde::{Deserialize, Serialize};

pub type PageId = u32;
pub type Lsn = u64;
pub type TxId = u64;
pub type RowId = u64;

pub const PAGE_SIZE: usize = 4096;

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

// Location of a row in storage
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RowLocation {
    pub page_id: PageId,
    pub slot: u16,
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