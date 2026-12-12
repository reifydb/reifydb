// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod batches;
pub mod series;

use std::sync::Arc;

use reifydb_runtime::sync::waiter::WaiterHandle;
use reifydb_value::value::datetime::DateTime;

#[derive(Clone, Debug)]
pub enum SeriesMessage {
	Tick(DateTime),
	Run {
		waiter: Arc<WaiterHandle>,
	},
	Shutdown,
}
