use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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