use crate::types::*;
use crate::table::Table;
use crate::wal::{Wal, WalRecord};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use std::io::{self, BufRead};
use std::path::PathBuf;
use std::sync::Arc;

pub struct SqlEngine {
    pub table: Table,
    pub current_tx: TxId,
}

impl SqlEngine {
    pub fn new(data_dir: PathBuf) -> std::io::Result<Self> {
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
        let current_tx = table.begin_transaction()?;

        Ok(Self { table, current_tx })
    }

    pub fn run_repl(&mut self) -> std::io::Result<()> {
        println!("tiny-sql: minimal Rust SQL-like skeleton with MVCC and transactions");
        
        let dialect = GenericDialect {};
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
                self.current_tx = self.table.begin_transaction()?;
                println!("Started transaction {}", self.current_tx);
                continue;
            }
            
            if line.trim().eq_ignore_ascii_case("commit") {
                self.table.commit_transaction(self.current_tx)?;
                println!("Committed transaction {}", self.current_tx);
                self.current_tx = self.table.begin_transaction()?;
                continue;
            }
            
            match self.execute_sql(&line, &dialect) {
                Ok(message) => println!("{}", message),
                Err(e) => println!("Error: {}", e),
            }
        }

        // Commit current transaction before exit
        self.table.commit_transaction(self.current_tx)?;
        
        // on exit, persist pages
        self.table.persist_pages()?;
        println!("Goodbye");
        Ok(())
    }

    fn execute_sql(&mut self, sql: &str, dialect: &GenericDialect) -> Result<String, String> {
        match Parser::parse_sql(dialect, sql) {
            Ok(stmts) => {
                for stmt in stmts {
                    match stmt {
                        sqlparser::ast::Statement::Insert { table_name, source, .. } => {
                            return self.handle_insert(table_name, source);
                        }
                        sqlparser::ast::Statement::Query(_q) => {
                            return self.handle_select(sql);
                        }
                        _ => {
                            return Err("Unsupported statement in demo".to_string());
                        }
                    }
                }
                Ok("No statements found".to_string())
            }
            Err(e) => {
                Err(format!("Parse error: {}", e))
            }
        }
    }

    fn handle_insert(&mut self, table_name: sqlparser::ast::ObjectName, source: Box<sqlparser::ast::Query>) -> Result<String, String> {
        if !table_name.to_string().to_lowercase().contains("users") {
            return Err("Only 'users' table supported in this demo".to_string());
        }

        if let sqlparser::ast::SetExpr::Values(vals) = &*source.body {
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
                
                match self.table.insert_row(values, self.current_tx) {
                    Ok(_) => Ok(format!("OK inserted (tx: {})", self.current_tx)),
                    Err(e) => Err(format!("Insert error: {}", e)),
                }
            } else {
                Err("No VALUES found".to_string())
            }
        } else {
            Err("Only VALUES (...) supported in INSERT".to_string())
        }
    }

    fn handle_select(&mut self, sql: &str) -> Result<String, String> {
        let s = sql.to_lowercase();
        if s.contains("select") && s.contains("from") && s.contains("users") {
            let rows = self.table.scan_all_for_transaction(self.current_tx);
            let mut result = String::new();
            for r in rows {
                // Print row values
                let values_str = r.values.iter()
                    .map(|v| format!("{}", v))
                    .collect::<Vec<_>>()
                    .join(", ");
                result.push_str(&format!("Row {}: [{}] (tx: {}, committed: {})\n", 
                         r.row_id, values_str, r.tx_id, 
                         r.commit_ts.map_or("no".to_string(), |ts| ts.to_string())));
            }
            Ok(result)
        } else {
            Err("Only SELECT * FROM users supported in this demo".to_string())
        }
    }
}