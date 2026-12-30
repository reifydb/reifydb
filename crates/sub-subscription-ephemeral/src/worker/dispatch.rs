// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_flow_async::engine::FlowEngineInner;
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::ephemeral_subscription::EphemeralSubscriptionId,
		},
		change::{Change, ChangeOrigin},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{error::TransactionError, multi::transaction::read::MultiReadTransaction};
use reifydb_value::error::ValueError;

use super::{EphemeralSubscriptionFlowState, EphemeralSubscriptionWorkerActor, EphemeralSubscriptionWorkerState};
use crate::{delivery::buffer::CommitRows, transaction::EphemeralTransaction};

impl EphemeralSubscriptionWorkerActor {
	pub(crate) fn process_dispatch(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		to_version: CommitVersion,
		changes: &[Change],
	) -> Result<(), ValueError> {
		if state.flows.is_empty() || !state.flow_engine.has_sources() {
			state.carry_lease = None;
			return Ok(());
		}

		let needed_min = version_the_flows_will_read_min(state, changes);
		let protect = match needed_min {
			Some(needed_min) => {
				Some(self.engine.multi().acquire_version_lease(needed_min).map_err(|e| {
					if TransactionError::is_snapshot_evicted(&e) {
						TransactionError::ConsumerOvertaken {
							version: needed_min,
							cutoff: self.engine.query_done_until(),
						}
						.into()
					} else {
						e
					}
				})?)
			}
			None => None,
		};
		match self.engine.multi().acquire_version_lease(to_version) {
			Ok(lease) if protect.is_some() => {
				let base_query = self.engine.multi().begin_query_at_version(
					self.engine.multi().generate_transaction_id(),
					&lease,
				)?;
				state.carry_lease = Some(lease);
				self.evaluate_batch(state, &base_query, changes);
				drop(base_query);
			}
			Ok(lease) => {
				state.carry_lease = Some(lease);
			}
			Err(_) if protect.is_none() => {}
			Err(e) => return Err(e),
		}
		drop(protect);
		hold_for_warming_flows(state, changes);
		Ok(())
	}

	pub(crate) fn replay_held(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		flow_id: FlowId,
		base_query: &MultiReadTransaction,
		held: &[Change],
	) -> Result<(), ValueError> {
		let EphemeralSubscriptionWorkerState {
			flow_engine,
			flows,
			..
		} = state;

		for change in held {
			let source_shape = match &change.origin {
				ChangeOrigin::Object(s) => *s,
				ChangeOrigin::Flow(_) => continue,
			};
			let Some(flow_entries) = flow_engine.flows_for_source_object(source_shape) else {
				continue;
			};
			for (entry_flow_id, operator_id) in flow_entries {
				if entry_flow_id != flow_id {
					continue;
				}
				let Some(flow_state) = flows.get_mut(&flow_id) else {
					return Ok(());
				};
				self.evaluate_flow(flow_engine, flow_state, base_query, change, flow_id, operator_id)?;
			}
		}
		Ok(())
	}

	fn evaluate_batch(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		base_query: &MultiReadTransaction,
		changes: &[Change],
	) {
		for change in changes {
			let source_shape = match &change.origin {
				ChangeOrigin::Object(s) => *s,
				ChangeOrigin::Flow(_) => continue,
			};
			let Some(flow_entries) = state.flow_engine.flows_for_source_object(source_shape) else {
				continue;
			};
			for (flow_id, operator_id) in flow_entries {
				let EphemeralSubscriptionWorkerState {
					flow_engine,
					flows,
					..
				} = &mut *state;
				let Some(flow_state) = flows.get_mut(&flow_id).filter(|fs| fs.held.is_none()) else {
					continue;
				};
				let evaluated = self.evaluate_flow(
					flow_engine,
					flow_state,
					base_query,
					change,
					flow_id,
					operator_id,
				);
				if let Err(error) = evaluated {
					let sub_id = flow_state.id;
					self.fail_flow(state, sub_id, flow_id, error);
				}
			}
		}
	}

	#[inline]
	fn evaluate_flow(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_state: &mut EphemeralSubscriptionFlowState,
		base_query: &MultiReadTransaction,
		change: &Change,
		flow_id: FlowId,
		operator_id: OperatorId,
	) -> Result<(), ValueError> {
		if change.version.commit <= flow_state.gate {
			return Ok(());
		}

		let version = self.engine.multi().acquire_version_lease(change.version.commit)?;
		{
			let mut buffer = flow_state.buffer.lock();
			buffer.begin_commit(CommitRows::of(change));
			buffer.hold_version(version);
		}
		let keyed = mem::take(&mut flow_state.keyed_state);

		let mut query = base_query.clone();
		query.read_as_of_version_inclusive(change.version.commit);

		let mut txn = EphemeralTransaction::new(
			Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			change.version.commit,
			query,
			self.catalog.clone(),
			keyed,
			flow_engine.clock().clone(),
			flow_engine.substrate().clone(),
		);
		txn.operator_queues = flow_state.operator_queues.clone();

		let flow_change =
			Change::from_flow(operator_id, change.version, change.diffs.clone(), change.changed_at);
		flow_engine.process(&mut txn, vec![flow_change], flow_id)?;
		flow_state.buffer.lock().release_version();
		txn.merge_state();
		flow_state.operator_queues = txn.take_operator_queues();
		flow_state.keyed_state = txn.take_state();
		Ok(())
	}

	fn fail_flow(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		sub_id: EphemeralSubscriptionId,
		flow_id: FlowId,
		error: ValueError,
	) {
		self.discard_flow(state, sub_id, flow_id);
		self.store.fail(&sub_id, *error.0);
	}
}

fn version_the_flows_will_read_min(
	state: &EphemeralSubscriptionWorkerState,
	changes: &[Change],
) -> Option<CommitVersion> {
	let mut needed_min: Option<CommitVersion> = None;
	for change in changes {
		let source_shape = match &change.origin {
			ChangeOrigin::Object(s) => *s,
			ChangeOrigin::Flow(_) => continue,
		};
		let Some(flow_entries) = state.flow_engine.flows_for_source_object(source_shape) else {
			continue;
		};
		let read_by_any_flow = flow_entries.iter().any(|(flow_id, _)| {
			state.flows.get(flow_id).is_some_and(|fs| fs.held.is_none() && change.version.commit > fs.gate)
		});
		if read_by_any_flow {
			needed_min = Some(needed_min.map_or(change.version.commit, |m| m.min(change.version.commit)));
		}
	}
	needed_min
}

fn hold_for_warming_flows(state: &mut EphemeralSubscriptionWorkerState, changes: &[Change]) {
	let EphemeralSubscriptionWorkerState {
		flow_engine,
		flows,
		..
	} = state;

	for change in changes {
		let source_shape = match &change.origin {
			ChangeOrigin::Object(s) => *s,
			ChangeOrigin::Flow(_) => continue,
		};
		let Some(flow_entries) = flow_engine.flows_for_source_object(source_shape) else {
			continue;
		};
		let mut holding: Vec<FlowId> = Vec::new();
		for (flow_id, _) in flow_entries {
			if holding.contains(&flow_id) {
				continue;
			}
			let Some(held) = flows
				.get_mut(&flow_id)
				.filter(|fs| change.version.commit > fs.gate)
				.and_then(|fs| fs.held.as_mut())
			else {
				continue;
			};
			held.push(change.clone());
			holding.push(flow_id);
		}
	}
}
