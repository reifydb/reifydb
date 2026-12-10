// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_value::value::{duration::Duration, queue::claim_count::ClaimCount};

#[derive(Debug, Clone)]
pub struct ConsumeRequest {
	pub subscription: String,
	pub worker: String,
	pub options: ConsumeOptions,
}

#[derive(Debug, Clone, Default)]
pub struct ConsumeOptions {
	pub batch: Option<ClaimCount>,
	pub lease_ttl: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Consuming {
	pub consumer: DurableConsumerId,
	pub subscription: String,
}

#[derive(Debug, Clone, Default)]
pub struct Acknowledgement {
	pub accept: Vec<String>,
	pub release: Vec<String>,
	pub reject: Vec<String>,
}
