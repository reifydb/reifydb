// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{fingerprint::RequestFingerprint, metrics::execution::StatementMetrics};
use reifydb_value::value::{datetime::DateTime, duration::Duration};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
	Query {
		fingerprint: RequestFingerprint,
		statements: Vec<StatementMetrics>,
	},
	Command {
		fingerprint: RequestFingerprint,
		statements: Vec<StatementMetrics>,
	},
	Admin {
		fingerprint: RequestFingerprint,
		statements: Vec<StatementMetrics>,
	},
}

define_event! {

	pub struct RequestExecutedEvent {
		pub request: Request,
		pub total: Duration,
		pub compute: Duration,
		pub success: bool,
		pub timestamp: DateTime,
	}
}
