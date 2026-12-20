// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sqlite::SqliteConfig;

use crate::{Memory, ServerBuilder, Sqlite};

pub fn memory() -> ServerBuilder<Memory> {
	ServerBuilder::new(Memory::new())
}

pub fn sqlite(config: SqliteConfig) -> ServerBuilder<Sqlite> {
	ServerBuilder::new(Sqlite::new(config))
}
