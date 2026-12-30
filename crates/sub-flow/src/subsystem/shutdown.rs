// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::engine::StandardEngine;
use reifydb_flow_async::transaction::{output_watermark::Published, substrate::FlowSubstrate};
use reifydb_model::key::output_watermark::OutputWatermarkKey;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::watermark::store::sweep;

pub struct FlowShutdownState {
	engine: StandardEngine,
	substrate: FlowSubstrate,
}

impl FlowShutdownState {
	pub fn new(engine: StandardEngine, substrate: FlowSubstrate) -> Self {
		Self {
			engine,
			substrate,
		}
	}

	pub fn persist_output_watermarks(&self) {
		if let Err(e) = sweep::<OutputWatermarkKey, Published>(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			self.engine.single(),
			self.substrate.output_watermarks.map(),
		) {
			panic!("flow shutdown could not persist its output watermarks: {e}");
		}
	}
}
