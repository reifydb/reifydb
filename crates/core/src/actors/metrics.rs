// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::datetime::DateTime;

use crate::event::{lifecycle::VersionEpochSampledEvent, metric::RequestExecutedEvent};

#[derive(Clone, Debug)]
pub enum MetricsMessage {
	Tick(DateTime),
	RequestExecuted(RequestExecutedEvent),
	VersionEpochSampled(VersionEpochSampledEvent),
}
