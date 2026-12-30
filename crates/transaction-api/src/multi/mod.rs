// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RangeScope {
	All,
	After(CommitVersion),
}

pub mod lease;
pub mod transaction;
pub mod types;
