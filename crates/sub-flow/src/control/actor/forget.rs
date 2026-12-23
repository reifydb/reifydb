// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::flow::{FlowActorMessage, ForgetScanned};
use reifydb_runtime::actor::context::Context;
use reifydb_value::error::ValueError;

use super::{FlowActor, FlowActorState};
use crate::control::scanner::ForgetScan;

impl FlowActor {
	pub(crate) fn request_forget_scan(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let request = state
			.flow_engine
			.request_forget_scan()
			.unwrap_or_else(|e| panic!("flow {} cannot read its forget queue: {e}", self.flow_id.0));
		let Some(request) = request else {
			return;
		};
		state.forget_scan += 1;
		let scan = state.forget_scan;
		let self_ref = ctx.self_ref().clone();
		let asked = self.scanner.send(ForgetScan {
			operator: request.operator,
			groups: request.groups,
			reply: Box::new(move |outcome| {
				let _ = self_ref.send(FlowActorMessage::ForgetScanned {
					scan,
					outcome,
				});
			}),
		});
		if asked.is_err() && !ctx.is_cancelled() {
			panic!("flow {} forget scanner stopped outside shutdown", self.flow_id.0);
		}
	}

	pub(crate) fn on_forget_scanned(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		scan: u64,
		outcome: Result<ForgetScanned, ValueError>,
	) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let scanned = outcome.unwrap_or_else(|e| panic!("flow {} forget scan failed: {e}", self.flow_id.0));
		if scan != state.forget_scan {
			return;
		}
		state.flow_engine.accept_forget_scan(scanned);
		if !state.committing && !state.awaiting_load && !state.backlog {
			let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
		}
	}
}
