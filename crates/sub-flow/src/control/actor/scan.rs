// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::flow::{CellsScanned, FlowActorMessage, ForgetScanned, ScannedRows};
use reifydb_runtime::actor::context::Context;
use reifydb_value::error::ValueError;

use super::{FlowActor, FlowActorState};
use crate::control::scanner::{CellScan, ForgetScan, RowScan, Scan};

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
		self.ask_scanner(
			ctx,
			Scan::Forget(ForgetScan {
				operator: request.operator,
				groups: request.groups,
				reply: Box::new(move |outcome| {
					let _ = self_ref.send(FlowActorMessage::ForgetScanned {
						scan,
						outcome,
					});
				}),
			}),
		);
	}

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
		self.ask_scanner(
			ctx,
			Scan::Row(RowScan {
				keys: request.keys,
				reply: Box::new(move |outcome| {
					let _ = self_ref.send(FlowActorMessage::RowsScanned {
						scan,
						outcome,
					});
				}),
			}),
		);
	}

	pub(crate) fn request_cell_scan(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let request = state
			.flow_engine
			.request_cell_scan()
			.unwrap_or_else(|e| panic!("flow {} cannot read its cell close queue: {e}", self.flow_id.0));
		let Some(request) = request else {
			return;
		};
		state.cell_scan += 1;
		let scan = state.cell_scan;
		let self_ref = ctx.self_ref().clone();
		self.ask_scanner(
			ctx,
			Scan::Cell(CellScan {
				operator: request.operator,
				groups: request.groups,
				reply: Box::new(move |outcome| {
					let _ = self_ref.send(FlowActorMessage::CellsScanned {
						scan,
						outcome,
					});
				}),
			}),
		);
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
		self.wake_after_scan(state, ctx);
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
		self.wake_after_scan(state, ctx);
	}

	pub(crate) fn on_cells_scanned(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		scan: u64,
		outcome: Result<CellsScanned, ValueError>,
	) {
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let scanned = outcome.unwrap_or_else(|e| panic!("flow {} cell scan failed: {e}", self.flow_id.0));
		if scan != state.cell_scan {
			return;
		}
		state.flow_engine.accept_cell_scan(scanned);
		self.wake_after_scan(state, ctx);
	}

	fn ask_scanner(&self, ctx: &Context<FlowActorMessage>, scan: Scan) {
		if self.scanner.send(scan).is_err() && !ctx.is_cancelled() {
			panic!("flow {} scanner stopped outside shutdown", self.flow_id.0);
		}
	}

	fn wake_after_scan(&self, state: &FlowActorState, ctx: &Context<FlowActorMessage>) {
		if !state.committing && !state.awaiting_load && !state.backlog {
			let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
		}
	}
}
