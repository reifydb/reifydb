// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod common;
mod store_single;
mod tiered_single;

use reifydb_testing_core::each_path::{self, Group};

fn main() {
	each_path::main(&[
		Group {
			module: "store_single::store_single_memory",
			dir: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts/single"),
			run: store_single::test_memory,
		},
		Group {
			module: "tiered_single::tiered_single",
			dir: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts/single"),
			run: tiered_single::test_tiered,
		},
		Group {
			module: "tiered_single::tiered_single_sqlite_reads",
			dir: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts/single"),
			run: tiered_single::test_tiered_sqlite_reads,
		},
	])
}
