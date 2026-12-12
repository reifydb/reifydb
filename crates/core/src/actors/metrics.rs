// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_runtime::sync::waiter::WaiterHandle;
use reifydb_value::value::datetime::DateTime;

use crate::event::{
	lifecycle::VersionEpochSampledEvent,
	metric::{MultiCommittedEvent, MultiSweptEvent, RequestExecutedEvent},
};

#[derive(Clone, Debug)]
pub enum MetricsMessage {
	Tick(DateTime),
	Flush {
		waiter: Arc<WaiterHandle>,
	},
	RequestExecuted(RequestExecutedEvent),
	MultiCommitted(MultiCommittedEvent),
	MultiSwept(MultiSweptEvent),
	VersionEpochSampled(VersionEpochSampledEvent),
}
