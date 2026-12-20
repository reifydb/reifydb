// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sqlite::SqliteConfig;

use crate::{EmbeddedBuilder, Memory, Sqlite};

pub fn memory() -> EmbeddedBuilder<Memory> {
	EmbeddedBuilder::new(Memory(()))
}

pub fn sqlite(config: SqliteConfig) -> EmbeddedBuilder<Sqlite> {
	EmbeddedBuilder::new(Sqlite {
		config,
		#[cfg(feature = "testing")]
		operator_hooks: None,
	})
}
