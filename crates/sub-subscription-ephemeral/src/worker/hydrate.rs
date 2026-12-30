// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, num::NonZeroU64, ops::ControlFlow, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_engine_api::{
	backfill::ScanOrder,
	ephemeral_subscription::{HydrateError, HydrateOutcome},
};
use reifydb_flow_async::engine::FlowEngineInner;
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::FlowId,
			id::ephemeral_subscription::EphemeralSubscriptionId,
		},
		change::Change,
	},
	internal_err,
};
use reifydb_runtime::context::{clock::Instant, transaction::TransactionContext};
use reifydb_subscription::store::HydrationGuard;
use reifydb_transaction_api::{
	multi::{lease::VersionLeaseGuard, transaction::read::MultiReadTransaction},
	staged::StagedCommit,
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId, partition::ScanPartitions},
};

use super::{EphemeralSubscriptionFlowState, EphemeralSubscriptionWorkerActor, EphemeralSubscriptionWorkerState};
use crate::{
	delivery::hydration::{backfill_sources, start_reads_everything},
	transaction::EphemeralTransaction,
};

impl EphemeralSubscriptionWorkerActor {
	pub(crate) fn run_hydrate(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		sub_id: EphemeralSubscriptionId,
		flow_id: FlowId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
	) -> Result<HydrateOutcome, HydrateError> {
		let hydrate_start = self.engine.clock().instant();
		let Some(flow_state) = state.flows.get(&flow_id).filter(|flow_state| flow_state.identity == identity)
		else {
			return Err(HydrateError::EphemeralSubscriptionNotFound);
		};
		if flow_state.held.is_none() {
			return Err(HydrateError::Internal(format!(
				"subscription {} is already live, so a second snapshot would announce its rows twice",
				sub_id.0
			)));
		}

		let flow = state.flow_engine.flow_by_id(flow_id).ok_or(HydrateError::EphemeralSubscriptionNotFound)?;
		let sources = backfill_sources(&flow)?;
		let partitioned = sources
			.iter()
			.map(|&source| {
				(source, flow_state.partitions.get(&source).cloned().unwrap_or(ScanPartitions::All))
			})
			.collect();
		let batch_size = row_batch_size(&self.catalog)?;
		let version = lease.version();
		let base_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &lease)?;
		let mut scan = self.engine.begin_query_at_version(&lease, identity)?;
		let reads_everything = start_reads_everything(&flow);

		let _hydration = HydrationGuard::new(&self.store, sub_id);

		let backfilled = {
			let EphemeralSubscriptionWorkerState {
				flow_engine,
				flows,
				..
			} = &mut *state;
			let flow_state = flows.get_mut(&flow_id).expect("hydrated flow registered");
			let buffer = flow_state.buffer.clone();
			self.engine.backfill_partitioned(
				Transaction::Query(&mut scan),
				&partitioned,
				batch_size,
				ScanOrder::NewestFirst,
				&mut |change, _| {
					self.apply_chunk(flow_engine, flow_state, &base_query, change, flow_id)?;
					if !reads_everything && buffer.lock().start_is_full() {
						return Ok(ControlFlow::Break(()));
					}
					Ok(ControlFlow::Continue(()))
				},
			)
		};
		backfilled.inspect_err(|_| self.discard_flow(state, sub_id, flow_id))?;

		let flow_state = state.flows.get_mut(&flow_id).expect("hydrated flow registered");
		let batches = {
			let mut buffer = flow_state.buffer.lock();
			buffer.hold_version(lease.clone());
			let batches = buffer.finish_start();
			buffer.release_version();
			batches
		};
		flow_state.gate = version;
		let held = flow_state.held.take().unwrap_or_default();
		self.replay_held(state, flow_id, &base_query, &held)
			.inspect_err(|_| self.discard_flow(state, sub_id, flow_id))?;
		self.delivery.commit_for(sub_id);

		Ok(self.build_outcome(version, hydrate_start, batches))
	}

	fn apply_chunk(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_state: &mut EphemeralSubscriptionFlowState,
		base_query: &MultiReadTransaction,
		change: Change,
		flow_id: FlowId,
	) -> Result<(), ValueError> {
		let mut txn = EphemeralTransaction::new(
			Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			change.version.commit,
			base_query.clone(),
			self.catalog.clone(),
			mem::take(&mut flow_state.keyed_state),
			flow_engine.clock().clone(),
			flow_engine.substrate().clone(),
		);
		txn.operator_queues = mem::take(&mut flow_state.operator_queues);
		flow_engine.process(&mut txn, vec![change], flow_id)?;
		txn.merge_state();
		flow_state.keyed_state = txn.take_state();
		flow_state.operator_queues = txn.take_operator_queues();
		Ok(())
	}

	pub(crate) fn discard_flow(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		sub_id: EphemeralSubscriptionId,
		flow_id: FlowId,
	) {
		state.flows.remove(&flow_id);
		state.flow_engine.remove_flow(flow_id);
		self.delivery.take_staged(sub_id);
	}

	fn build_outcome(
		&self,
		version: CommitVersion,
		hydrate_start: Instant,
		batches: StagedCommit,
	) -> HydrateOutcome {
		let elapsed = hydrate_start.elapsed();
		let elapsed_nanos = elapsed.as_nanos() as i64;
		let total = Duration::from_nanoseconds(elapsed_nanos).unwrap_or_default();

		HydrateOutcome {
			version,
			batches,
			total,
		}
	}
}

fn row_batch_size(catalog: &Catalog) -> Result<NonZeroU64, ValueError> {
	match NonZeroU64::new(u64::from(catalog.get_config_uint16(ConfigKey::QueryRowBatchSize))) {
		Some(batch_size) => Ok(batch_size),
		None => internal_err!("QUERY_ROW_BATCH_SIZE is 0, which its config validation rejects"),
	}
}
