// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use common::Runner;
use reifydb_store_single::tier::commit::buffer::SingleCommitBufferTier;
use reifydb_testing_core::testscript::runner::run_path;

use super::common;

pub fn test_memory(path: &Path) {
	let storage = SingleCommitBufferTier::memory();
	run_path(&mut Runner::new(storage), path).expect("test failed")
}
