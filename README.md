# SQLite Light - Modular Rust Database Engine

A modular SQLite-like database engine implementation in Rust, featuring:

## Core Features ✅

- **Binary Row Encoding**: Efficient struct serialization using bincode
- **B+ Tree Indexing**: Primary key mapping to (page, slot) locations
- **Write-Ahead Logging (WAL)**: With LSN tracking for crash recovery
- **MVCC Transactions**: Multi-version concurrency control with isolation
- **Crash Recovery**: Comprehensive recovery scenarios and testing

## Modular Architecture 🏗️

The codebase is organized into focused modules:

- `src/lib.rs` - Library entry point and module declarations
- `src/types.rs` - Core data types and structures
- `src/page.rs` - Page-level storage management
- `src/wal.rs` - Write-ahead logging with LSN tracking
- `src/index.rs` - B+ tree primary key indexing
- `src/transaction.rs` - MVCC transaction management
- `src/table.rs` - High-level table operations
- `src/engine.rs` - SQL parsing and REPL interface
- `src/main.rs` - Simple application entry point

## Quick Start 🚀

### Run the Interactive REPL

```bash
cargo run
```

### Supported SQL Commands

```sql
-- Transaction control
BEGIN;
COMMIT;

-- Data manipulation
INSERT INTO users (name, age) VALUES ('Alice', 25);
INSERT INTO users (name, age) VALUES ('Bob', 30);

-- Queries
SELECT * FROM users;

-- Exit
quit
```

### Use as Library

```rust
use sqlite_light::engine::SqlEngine;

fn main() -> std::io::Result<()> {
    let data_dir = std::env::current_dir()?.join("data");
    let mut engine = SqlEngine::new(data_dir)?;
    engine.run_repl()
}
```

## Advanced Features 🔧

### MVCC Transaction Isolation

- Transactions see consistent snapshots
- Uncommitted changes isolated between transactions
- Proper visibility rules implementation

### Crash Recovery Testing

```bash
cargo test  # Runs comprehensive crash recovery scenarios
```

### WAL with LSN Protection

- Log Sequence Numbers prevent duplicate applies
- Smart recovery from checkpoints
- Efficient replay mechanisms

## Architecture Documentation 📚

See `MODULAR_STRUCTURE.md` for detailed architecture documentation including:

- Module dependencies
- Design patterns used
- Extension points for new features

## Development Notes ⚠️

This is an educational/demonstration project showing database internals.
NOT production-ready - simplified for learning purposes.

**Key Simplifications:**

- Fixed 4KB pages
- In-memory B+ tree (not persisted to pages)
- Simple BTreeMap-based indexing
- Basic SQL parsing (INSERT/SELECT only)

## Future Enhancements 🎯

- [ ] Persistent B+ tree implementation
- [ ] Multiple table support
- [ ] Query optimization
- [ ] More SQL syntax support
- [ ] Network protocol
- [ ] Concurrent access improvements

## Testing 🧪

```bash
cargo test                    # Run all tests
cargo test recovery          # Crash recovery tests
cargo test mvcc              # MVCC visibility tests
cargo test lsn               # LSN protection tests
```

Files generated at runtime:

- `data/wal.log` - Write-ahead log
- `data/users.dat` - Table data pages
- `data/users.idx` - Primary key index
