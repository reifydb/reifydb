// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::actors::flow::{CellsScanned, ForgetScanned, ScannedRows};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{interface::catalog::flow::OperatorId, key::operator::state::group::GroupId};
use reifydb_runtime::actor::{
	context::Context,
	system::{ActorConfig, ActorHandle},
	traits::{Actor, Directive},
};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_value::error::ValueError;

use crate::control::scanner::scan::{CELL_SCAN_ROWS, FORGET_SCAN_ROWS, scan_cells, scan_groups, scan_rows};

pub mod scan;

pub type ScannerHandle = ActorHandle<Scan>;

pub type ScanReply<T> = Box<dyn FnOnce(Result<T, ValueError>) + Send>;

pub enum Scan {
	Forget(ForgetScan),
	Row(RowScan),
	Cell(CellScan),
}

pub struct ForgetScan {
	pub operator: OperatorId,
	pub groups: Vec<GroupId>,
	pub reply: ScanReply<ForgetScanned>,
}

pub struct RowScan {
	pub keys: Vec<EncodedKey>,
	pub reply: ScanReply<ScannedRows>,
}

pub struct CellScan {
	pub operator: OperatorId,
	pub groups: Vec<GroupId>,
	pub reply: ScanReply<CellsScanned>,
}

pub struct Scanner {
	engine: StandardEngine,
	operators: OperatorStore,
}

impl Scanner {
	pub fn new(engine: StandardEngine) -> Self {
		Self {
			operators: engine.operator_state(),
			engine,
		}
	}
}

impl Actor for Scanner {
	type State = ();
	type Message = Scan;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			Scan::Forget(scan) => (scan.reply)(scan_groups(
				&self.operators,
				scan.operator,
				&scan.groups,
				FORGET_SCAN_ROWS,
			)),
			Scan::Row(scan) => (scan.reply)(scan_rows(&self.engine, scan.keys)),
			Scan::Cell(scan) => {
				(scan.reply)(scan_cells(&self.operators, scan.operator, &scan.groups, CELL_SCAN_ROWS))
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

#[cfg(test)]
mod tests;
