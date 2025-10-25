use crate::types::*;

#[derive(Debug)]
pub struct Page {
    pub id: PageId,
    pub data: Vec<u8>, // raw page bytes
    pub dirty: bool,
    pub lsn: Lsn,      // Last LSN that modified this page
}

impl Page {
    pub fn new(id: PageId) -> Self {
        Self {
            id,
            data: vec![0u8; PAGE_SIZE],
            dirty: true,
            lsn: 0,
        }
    }

    // Append a serialized Row to the page
    pub fn append_row(&mut self, row: &Row) -> Option<u16> {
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

    pub fn iter_rows(&self) -> Vec<Row> {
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

    pub fn set_lsn(&mut self, lsn: Lsn) {
        self.lsn = lsn;
        // Store LSN in bytes 2-9 of page
        let lsn_bytes = lsn.to_le_bytes();
        self.data[2..10].copy_from_slice(&lsn_bytes);
        self.dirty = true;
    }

    pub fn get_lsn(&self) -> Lsn {
        if self.data.len() >= 10 {
            let lsn_bytes: [u8; 8] = self.data[2..10].try_into().unwrap_or([0; 8]);
            u64::from_le_bytes(lsn_bytes)
        } else {
            0
        }
    }
}