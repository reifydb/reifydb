// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_flow_async::{
	engine::{FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction},
};
use reifydb_model::{
	actors::pending::Pending,
	common::{ChangeVersion, CommitVersion},
	interface::{catalog::flow::FlowId, change::Change},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::commit::slice::{SliceComputer, feed_member, process_unit};

impl SliceComputer {
	#[instrument(name = "flow::slice::compute_layers", level = "trace", skip_all, fields(source_count = groups.len()))]
	pub(crate) fn compute_layers(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		state_version: CommitVersion,
		groups: Vec<Vec<Change>>,
	) -> Result<(Vec<(Pending, bool)>, OutputWatermarkHolds), ValueError> {
		let catalog: Catalog = self.engine.catalog();
		let interceptors = self.engine.create_interceptors();

		let (current, state_lease) = self.engine.acquire_current_snapshot_lease()?;
		let base_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &state_lease)?;
		let state_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &state_lease)?;

		let mut query = base_query;
		query.read_as_of_version_inclusive(state_version);

		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: state_version,
			pending: Pending::new(),
			query: Some(query),
			state_query: Some(state_query),
			catalog,
			interceptors,
			clock: self.engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: self.lookup.clone(),
		});
		txn.snapshot = current;

		flow_engine.begin_source_watermarks(&mut txn)?;
		let mut emitted = Vec::with_capacity(groups.len());
		for (index, changes) in groups.into_iter().enumerate() {
			if index > 0 {
				txn.pending.push_layer();
			}
			txn.emitted = false;
			process_unit(flow_engine, &mut txn, flow_id, &self.members, changes)?;
			emitted.push(txn.emitted);
		}
		let holds = self.unit_holds(flow_engine, &mut txn, flow_id)?;
		flow_engine.stage_source_watermarks(&txn);
		flow_engine.record_reads(&mut txn);

		let layers = txn.take_pending().into_layers();
		Ok((layers.into_iter().zip(emitted).collect(), holds))
	}

	pub fn tick(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		cursor: CommitVersion,
	) -> Result<(Pending, bool, OutputWatermarkHolds), ValueError> {
		let (state_version, lease) = self.engine.acquire_current_snapshot_lease()?;
		let query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &lease)?;
		let state_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &lease)?;

		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: state_version,
			pending: Pending::new(),
			query: Some(query),
			state_query: Some(state_query),
			catalog: self.engine.catalog(),
			interceptors: self.engine.create_interceptors(),
			clock: self.engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: self.lookup.clone(),
		});
		txn.position = cursor;

		flow_engine.begin_source_watermarks(&mut txn)?;
		if !self.members.is_empty() {
			txn.capture_emits();
		}
		flow_engine.process_tick(&mut txn, flow_id, cursor)?;
		let version = ChangeVersion::from(cursor);
		let changed_at = self.engine.clock().now();
		for (member, parent_view) in self.members.iter() {
			feed_member(flow_engine, &mut txn, *member, *parent_view, version, changed_at)?;
			flow_engine.process_tick(&mut txn, *member, cursor)?;
		}

		let holds = self.unit_holds(flow_engine, &mut txn, flow_id)?;
		flow_engine.stage_source_watermarks(&txn);
		flow_engine.record_reads(&mut txn);
		let emitted = txn.emitted;
		Ok((txn.take_pending(), emitted, holds))
	}
}
