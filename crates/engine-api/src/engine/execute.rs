// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, num::NonZeroU64, ops::Range, sync::Arc};

use reifydb_catalog_api::{
	catalog::{Catalog, name::QualifiedName},
	error::kind::{CatalogObjectKind, NameKind},
	vtable::{
		UserVTableDataFunction,
		user::{UserVTable, UserVTableColumn, registry::UserVTableEntry},
	},
};
use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::retry::RetryStrategy;
use reifydb_model::{
	execution::ExecutionResult,
	interface::{
		catalog::{
			column::Column,
			column_block::ColumnBlock,
			ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
			id::{column::ColumnId, object::NamespaceId},
			object::ObjectId,
			ringbuffer::RingBuffer,
			series::Series,
			storage::StorageId,
			vtable::{VTable, VTableId},
		},
		resolved::buffer::ResolvedSeries,
	},
	internal,
	key::any::TaggedKey,
	metrics::sample::MetricKind,
	ring::Ring,
};
use reifydb_runtime::context::stop::StopSignal;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		identity::IdentityId,
		partition::{Partition, ScanPartitions},
		row_number::RowNumber,
	},
};
use tracing::instrument;

use crate::{
	backfill::{BackfillScan, ScanOrder},
	engine::{
		StandardEngine,
		run::RunTransaction,
		runtime::{ConsumeChange, EphemeralSubscribeDone},
	},
};

impl StandardEngine {
	pub fn admin_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		self.admin_until(identity, rql, params, &StopSignal::never())
	}

	#[instrument(name = "engine::admin_as", level = "debug", skip(self, params, stop), fields(rql = %rql))]
	pub fn admin_until(
		&self,
		identity: IdentityId,
		rql: &str,
		params: Params,
		stop: &StopSignal,
	) -> ExecutionResult {
		RetryStrategy::default().execute(self.rng(), rql, || match self.admin_run_transaction(identity, rql) {
			Ok(transaction) => self.runtime.run(transaction, rql, params.clone(), stop.new_attempt()),
			Err(refused) => refused,
		})
	}

	pub fn command_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		self.command_until(identity, rql, params, &StopSignal::never())
	}

	#[instrument(name = "engine::command_as", level = "debug", skip(self, params, stop), fields(rql = %rql))]
	pub fn command_until(
		&self,
		identity: IdentityId,
		rql: &str,
		params: Params,
		stop: &StopSignal,
	) -> ExecutionResult {
		RetryStrategy::default().execute(self.rng(), rql, || {
			match self.command_run_transaction(identity, rql) {
				Ok(transaction) => {
					self.runtime.run(transaction, rql, params.clone(), stop.new_attempt())
				}
				Err(refused) => refused,
			}
		})
	}

	pub fn query_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		self.query_until(identity, rql, params, &StopSignal::never())
	}

	#[instrument(name = "engine::query_as", level = "debug", skip(self, params, stop), fields(rql = %rql))]
	pub fn query_until(
		&self,
		identity: IdentityId,
		rql: &str,
		params: Params,
		stop: &StopSignal,
	) -> ExecutionResult {
		match self.query_run_transaction(identity, rql) {
			Ok(transaction) => self.runtime.run(transaction, rql, params, stop.clone()),
			Err(refused) => refused,
		}
	}

	pub fn admin_run_transaction(
		&self,
		identity: IdentityId,
		rql: &str,
	) -> Result<RunTransaction, ExecutionResult> {
		if let Some(error) = self.reject_request(identity) {
			return Err(ExecutionResult::from_error(error));
		}
		self.begin_admin(identity).map(RunTransaction::Admin).map_err(|error| fail_begin(error, rql))
	}

	pub fn command_run_transaction(
		&self,
		identity: IdentityId,
		rql: &str,
	) -> Result<RunTransaction, ExecutionResult> {
		if let Some(error) = self.reject_request(identity) {
			return Err(ExecutionResult::from_error(error));
		}
		self.begin_command(identity).map(RunTransaction::Command).map_err(|error| fail_begin(error, rql))
	}

	pub fn query_run_transaction(
		&self,
		identity: IdentityId,
		rql: &str,
	) -> Result<RunTransaction, ExecutionResult> {
		self.begin_query(identity).map(RunTransaction::Query).map_err(|error| fail_begin(error, rql))
	}

	fn reject_request(&self, identity: IdentityId) -> Option<ValueError> {
		if let Err(e) = self.reject_if_read_only() {
			return Some(e);
		}
		if let Err(e) = self.reject_if_shutting_down(identity) {
			return Some(e);
		}
		None
	}

	pub fn ephemeral_subscribe_as(
		&self,
		identity: IdentityId,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		self.ephemeral_subscribe_until(identity, query, params, options, &StopSignal::never())
	}

	#[instrument(name = "engine::ephemeral_subscribe_as", level = "debug", skip(self, params, options, stop), fields(query = %query))]
	pub fn ephemeral_subscribe_until(
		&self,
		identity: IdentityId,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
		stop: &StopSignal,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		self.begin_stoppable_query(identity, stop)
			.and_then(|mut txn| self.runtime.ephemeral_subscribe(&mut txn, query, params, options))
			.map_err(|error| name_rql(error, query))
	}

	#[instrument(name = "engine::ephemeral_subscribe_then", level = "debug", skip(self, params, options, stop, done), fields(query = %query))]
	pub fn ephemeral_subscribe_then(
		&self,
		identity: IdentityId,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
		stop: &StopSignal,
		done: impl FnOnce(Result<EphemeralSubscribeOutcome, ValueError>) + Send + 'static,
	) {
		let rql = query.to_string();
		let done: EphemeralSubscribeDone =
			Box::new(move |outcome| done(outcome.map_err(|error| name_rql(error, &rql))));
		match self.begin_stoppable_query(identity, stop) {
			Ok(txn) => self.runtime.ephemeral_subscribe_then(txn, query, params, options, done),
			Err(error) => done(Err(error)),
		}
	}

	fn begin_stoppable_query(
		&self,
		identity: IdentityId,
		stop: &StopSignal,
	) -> Result<QueryTransaction, ValueError> {
		let mut txn = self.begin_query(identity)?;
		let context = txn.context().with_stop(stop.clone());
		Transaction::Query(&mut txn).set_context(context);
		Ok(txn)
	}

	#[instrument(name = "engine::durable_subscription_authorize_connect", level = "debug", skip(self))]
	pub fn durable_subscription_authorize_connect(
		&self,
		identity: IdentityId,
		namespace: &str,
		name: &str,
	) -> Result<(), ValueError> {
		self.begin_query(identity).and_then(|mut txn| {
			self.runtime.durable_subscription_authorize_connect(&mut txn, namespace, name)
		})
	}

	pub fn backfill_cursor(&self, sources: &[ObjectId]) -> Box<dyn BackfillScan> {
		self.runtime.backfill_cursor(sources)
	}

	pub fn backfill_partitioned(
		&self,
		tx: Transaction<'_>,
		sources: &BTreeMap<ObjectId, ScanPartitions>,
		batch_size: NonZeroU64,
		order: ScanOrder,
		consume: &mut ConsumeChange<'_>,
	) -> Result<(), ValueError> {
		self.runtime.backfill_partitioned(tx, sources, batch_size, order, consume)
	}

	pub fn series_bucket_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &ResolvedSeries,
		bucket: Range<u64>,
		partition: Option<&Partition>,
		tags: &[Option<u8>],
	) -> Result<Option<(Vec<Row>, RowLayout)>, ValueError> {
		self.runtime.series_bucket_rows(admin, series, bucket, partition, tags)
	}

	pub fn sealed_series_block(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError> {
		self.runtime.sealed_series_block(txn, series, block)
	}

	pub fn release_ring_rows(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &mut Ring,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
		self.runtime.release_ring_rows(&self.catalog, txn, ringbuffer, ring, requests)
	}

	pub fn save_ring(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &Ring,
	) -> Result<(), ValueError> {
		self.runtime.save_ring(&self.catalog, txn, ringbuffer, ring)
	}

	pub fn forget_empty_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partitions: Vec<Partition>,
	) -> Result<(), ValueError> {
		self.runtime.forget_empty_partitions(txn, storage, partitions)
	}

	pub fn register_virtual_table<T: UserVTable>(
		&self,
		namespace_id: NamespaceId,
		name: &str,
		table: T,
	) -> Result<VTableId, ValueError> {
		let catalog = self.catalog();
		let table_id = self.virtual_table_registry.allocate_id();

		let table_columns = table.vtable();
		reject_counter_column(namespace_id, name, &table_columns)?;
		let def = build_vtable(&catalog, table_id, namespace_id, name, &table_columns)?;

		let system = IdentityId::system();
		let mut query = self.begin_query(system)?;
		reject_taken_name(&catalog, &mut query, namespace_id, name)?;
		self.publish_virtual_table(&catalog, def, table)?;
		Ok(table_id)
	}

	fn publish_virtual_table<T>(&self, catalog: &Catalog, def: Arc<VTable>, table: T) -> Result<(), ValueError>
	where
		T: UserVTable,
	{
		catalog.register_vtable_user(def.clone())?;

		let data_fn: UserVTableDataFunction = Arc::new(move |_params| table.get());

		let entry = UserVTableEntry {
			def: def.clone(),
			data_fn,
		};
		self.virtual_table_registry.register(def.namespace, def.name.clone(), entry);
		Ok(())
	}
}

fn fail_begin(error: ValueError, rql: &str) -> ExecutionResult {
	ExecutionResult::from_error(name_rql(error, rql))
}

fn name_rql(mut error: ValueError, rql: &str) -> ValueError {
	error.with_rql(rql.to_string());
	error
}

fn reject_counter_column(namespace: NamespaceId, name: &str, columns: &[UserVTableColumn]) -> Result<(), ValueError> {
	if name == "current"
		&& let Some(column) = columns.iter().find(|column| column.kind == MetricKind::Counter)
	{
		return Err(error!(internal!(
			"virtual table '{}' in namespace {:?} declares column '{}' with kind Counter; a table named 'current' may only publish levels, deltas, cumulatives and distributions",
			name,
			namespace,
			column.name
		)));
	}
	Ok(())
}

fn build_vtable(
	catalog: &Catalog,
	id: VTableId,
	namespace: NamespaceId,
	name: &str,
	columns: &[UserVTableColumn],
) -> Result<Arc<VTable>, ValueError> {
	let columns = convert_vtable_user_columns_to_columns(catalog, name, columns)?;
	let name = name.to_string();
	let def = VTable {
		id,
		namespace,
		name,
		columns,
	};
	Ok(Arc::new(def))
}

fn reject_taken_name(
	catalog: &Catalog,
	query: &mut QueryTransaction,
	namespace: NamespaceId,
	name: &str,
) -> Result<(), ValueError> {
	catalog.reject_name_taken(
		&mut Transaction::Query(query),
		QualifiedName {
			namespace,
			name: &Fragment::internal(name),
		},
		NameKind::VirtualTable,
	)
}

fn convert_vtable_user_columns_to_columns(
	catalog: &Catalog,
	name: &str,
	columns: &[UserVTableColumn],
) -> Result<Vec<Column>, ValueError> {
	catalog.reject_too_many_columns(CatalogObjectKind::VirtualTable, &Fragment::internal(name), columns.len())?;
	columns.iter()
		.enumerate()
		.map(|(idx, col)| {
			let constraint = col.type_constraint();
			Ok(Column {
				id: ColumnId(idx as u64),
				name: col.name.clone(),
				constraint,
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			})
		})
		.collect()
}
