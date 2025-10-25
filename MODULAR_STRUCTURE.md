# SQLite Light - Modular Structure

## Overview

Dự án đã được refactor từ file `main.rs` monolithic (~1100 lines) thành kiến trúc modular với 8 files riêng biệt, dễ bảo trì và mở rộng.

## Module Structure

### Core Library (`src/lib.rs`)

- Entry point của library
- Khai báo và re-export tất cả modules
- Cung cấp public API cho external usage

### Data Types (`src/types.rs`)

- **Purpose**: Định nghĩa các kiểu dữ liệu cơ bản
- **Contains**:
  - `PageId`, `Lsn`, `TxId`, `RowId` type aliases
  - `Value` enum (Null, Integer, Text, Blob, Real)
  - `Row` struct với MVCC fields
  - `RowLocation` struct
- **Dependencies**: None (foundation module)

### Storage Layer (`src/page.rs`)

- **Purpose**: Quản lý page-level storage
- **Contains**:
  - `Page` struct với LSN tracking
  - Binary row serialization/deserialization
  - Row append và iteration methods
- **Dependencies**: `types`

### Write-Ahead Logging (`src/wal.rs`)

- **Purpose**: WAL implementation với LSN tracking
- **Contains**:
  - `WalRecord` enum (Insert, Commit, Checkpoint)
  - `Wal` struct với checkpoint support
  - Recovery methods (`replay`, `replay_from_lsn`)
- **Dependencies**: `types`

### Indexing (`src/index.rs`)

- **Purpose**: B+ tree primary key indexing
- **Contains**:
  - `BTreeIndex` wrapper around `BTreeMap`
  - Key-to-location mapping
  - Serialization support
- **Dependencies**: `types`

### Transaction Management (`src/transaction.rs`)

- **Purpose**: MVCC và transaction control
- **Contains**:
  - `Transaction`, `TransactionState` structs
  - `TransactionManager` với visibility rules
  - MVCC isolation implementation
- **Dependencies**: `types`

### Table Operations (`src/table.rs`)

- **Purpose**: High-level table interface
- **Contains**:
  - `Table` struct integrating all components
  - CRUD operations với transaction support
  - Recovery và checkpoint methods
- **Dependencies**: All other modules

### SQL Engine (`src/engine.rs`)

- **Purpose**: SQL parsing và REPL interface
- **Contains**:
  - `SqlEngine` với SQL statement handling
  - User interaction (REPL)
  - Command parsing và execution
- **Dependencies**: `table`, `sqlparser`

### Main Entry Point (`src/main.rs`)

- **Purpose**: Application entry point
- **Contains**: Simple main function sử dụng `SqlEngine`
- **Dependencies**: `sqlite_light::engine`

## Benefits of Modular Design

1. **Separation of Concerns**: Mỗi module có trách nhiệm riêng biệt
2. **Maintainability**: Code dễ đọc, sửa và test
3. **Reusability**: Components có thể được reuse
4. **Testability**: Dễ viết unit tests cho từng module
5. **Scalability**: Dễ thêm features mới

## Dependencies Graph

```
main.rs
  └── engine.rs
      └── table.rs
          ├── page.rs → types.rs
          ├── wal.rs → types.rs
          ├── index.rs → types.rs
          └── transaction.rs → types.rs
```

## Usage Examples

### As Library

```rust
use sqlite_light::engine::SqlEngine;

let mut engine = SqlEngine::new(data_dir)?;
engine.run_repl()?;
```

### As Binary

```bash
cargo run
# Interactive REPL starts
```

### Import Individual Modules

```rust
use sqlite_light::table::Table;
use sqlite_light::wal::Wal;
use sqlite_light::types::{Value, Row};
```

## Test Coverage

- Tất cả tests đã được giữ nguyên trong `src/main_old.rs`
- Tests có thể được migrate về các module tương ứng
- Crash recovery, MVCC, LSN protection đều hoạt động

## Future Enhancements

1. Tách tests ra các module riêng
2. Thêm benchmarks cho performance
3. Documentation improvements
4. Error handling enhancements
5. Configuration management module
