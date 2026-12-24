// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_flow::txn::Intern;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	flow::dag::FlowDag,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		change::Change,
	},
};
use reifydb_value::{error::ValueError, reifydb_assertions};
use tracing::instrument;

use crate::{engine::FlowEngineInner, operator::host::TxnHostContext, transaction::FlowTransaction};

impl FlowEngineInner {
	#[instrument(name = "flow::engine::process_tick", level = "debug", skip(self, txn), fields(
		flow_id = ?flow_id,
		cursor = cursor.0
	))]
	pub fn process_tick<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow_id: FlowId,
		cursor: CommitVersion,
	) -> Result<(), ValueError> {
		let flow = match self.flows.get(&flow_id) {
			Some(f) => f.clone(),
			None => return Ok(()),
		};

		let topo = flow.topological_order();

		reifydb_assertions! {
			if let Some(version_floor) = txn.lookup_floor() {
				assert!(
					cursor >= version_floor,
					"flow {} ticked at {} below its lookup lease floor {}: a lookup downstream reads history that may be gone",
					flow_id.0,
					cursor.0,
					version_floor.0
				);
			}
		}
		self.dispatch_operator_ticks(txn, &flow, ChangeVersion::from(cursor), topo)?;
		self.dispatch_due_timers(txn, &flow, ChangeVersion::from(cursor), topo)?;
		Ok(())
	}

	fn dispatch_operator_ticks<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		version: ChangeVersion,
		topo: &[OperatorId],
	) -> Result<(), ValueError> {
		let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
		for operator_id in topo {
			let Some(operator) = self.operators.get_mut(&(flow.id, *operator_id)) else {
				continue;
			};
			let mut host = TxnHostContext::with_forget(txn, operator.id(), operator.forget())
				.with_member_states(operator.member_states())
				.with_scans(&mut self.forget_scans);
			let Some(result) = operator.on_tick(&mut host)? else {
				continue;
			};
			let Some(node) = flow.get_operator(operator_id) else {
				continue;
			};
			result.fan_out(*operator_id, version, &node.outputs, node.ty.members().len(), &mut pending)?;
		}
		if !pending.is_empty() {
			self.run_topology(txn, flow, pending, topo)?;
		}
		Ok(())
	}
}
