// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::flow::{FlowActorMessage, ScannedRows};
use reifydb_runtime::actor::context::Context;
use reifydb_value::error::ValueError;

use super::{FlowActor, FlowActorState};
use crate::control::scanner::rows::RowScan;

impl FlowActor {
	pub(crate) fn request_row_scan(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let request = state
			.flow_engine
			.request_row_scan()
			.unwrap_or_else(|e| panic!("flow {} cannot read its row ttl queue: {e}", self.flow_id.0));
		let Some(request) = request else {
			return;
		};
		state.row_scan += 1;
		let scan = state.row_scan;
		let self_ref = ctx.self_ref().clone();
		let asked = self.row_scanner.send(RowScan {
			keys: request.keys,
			reply: Box::new(move |outcome| {
				let _ = self_ref.send(FlowActorMessage::RowsScanned {
					scan,
					outcome,
				});
			}),
		});
		if asked.is_err() && !ctx.is_cancelled() {
			panic!("flow {} row scanner stopped outside shutdown", self.flow_id.0);
		}
	}

	pub(crate) fn on_rows_scanned(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		scan: u64,
		outcome: Result<ScannedRows, ValueError>,
	) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let scanned = outcome.unwrap_or_else(|e| panic!("flow {} row scan failed: {e}", self.flow_id.0));
		if scan != state.row_scan {
			return;
		}
		state.flow_engine.accept_row_scan(scanned);
		if !state.committing && !state.awaiting_load && !state.backlog {
			let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
		}
	}
}
