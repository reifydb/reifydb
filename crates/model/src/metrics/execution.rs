// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::duration::Duration;
use serde::{Deserialize, Serialize};

use crate::{
	common::{
		CommitVersion,
		progress::{DurableVersion, WrittenVersion},
	},
	fingerprint::{RequestFingerprint, StatementFingerprint},
};

pub const NORMALIZED_RQL_BYTES_MAX: usize = 4 * 1024;

pub fn cut_normalized_rql(text: &str) -> &str {
	&text[..text.floor_char_boundary(NORMALIZED_RQL_BYTES_MAX)]
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionMetrics {
	pub fingerprint: RequestFingerprint,
	pub statements: Vec<StatementMetrics>,
	pub total: Duration,
	pub compute: Duration,
	pub commit_version: Option<CommitVersion>,
	pub written_version: WrittenVersion,
	pub durable_version: DurableVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementMetrics {
	pub fingerprint: StatementFingerprint,
	pub normalized_rql: Arc<str>,
	pub compile_duration: Duration,
	pub execute_duration: Duration,
	pub rows_affected: u64,
}
