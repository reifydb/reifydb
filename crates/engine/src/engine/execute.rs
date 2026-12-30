// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::{
	catalog::{Catalog, name::QualifiedName},
	error::kind::{CatalogObjectKind, NameKind},
	vtable::{
		UserVTableDataFunction,
		user::{UserVTable, UserVTableColumn, registry::UserVTableEntry},
	},
};
use reifydb_core::retry::RetryStrategy;
use reifydb_model::{
	execution::ExecutionResult,
	interface::catalog::{
		column::Column,
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
		id::{column::ColumnId, object::NamespaceId},
		vtable::{VTable, VTableId},
	},
	internal,
	metrics::sample::MetricKind,
};
use reifydb_runtime::context::stop::StopSignal;
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::{error, error::ValueError, fragment::Fragment, params::Params, value::identity::IdentityId};
use tracing::instrument;

use crate::engine::{
	StandardEngine,
	run::{QueryRun, RunTransaction},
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
		RetryStrategy::default().execute(self.rng(), rql, || {
			self.begin_admin_run(identity, rql, params.clone()).with_stop(stop.new_attempt()).run_to_end()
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
			self.begin_command_run(identity, rql, params.clone()).with_stop(stop.new_attempt()).run_to_end()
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
		self.begin_query_run(identity, rql, params).with_stop(stop.clone()).run_to_end()
	}

	pub fn begin_admin_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		if let Some(error) = self.reject_request(identity) {
			return QueryRun::ended(self.executor.clone(), ExecutionResult::from_error(error));
		}
		match self.begin_admin(identity) {
			Ok(txn) => QueryRun::new(self.executor.clone(), RunTransaction::Admin(txn), rql, params),
			Err(error) => QueryRun::ended(self.executor.clone(), fail_begin(error, rql)),
		}
	}

	pub fn begin_command_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		if let Some(error) = self.reject_request(identity) {
			return QueryRun::ended(self.executor.clone(), ExecutionResult::from_error(error));
		}
		match self.begin_command(identity) {
			Ok(txn) => QueryRun::new(self.executor.clone(), RunTransaction::Command(txn), rql, params),
			Err(error) => QueryRun::ended(self.executor.clone(), fail_begin(error, rql)),
		}
	}

	pub fn begin_query_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		match self.begin_query(identity) {
			Ok(txn) => QueryRun::new(self.executor.clone(), RunTransaction::Query(txn), rql, params),
			Err(error) => QueryRun::ended(self.executor.clone(), fail_begin(error, rql)),
		}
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
		self.begin_query(identity)
			.and_then(|mut txn| {
				let context = txn.context().with_stop(stop.clone());
				Transaction::Query(&mut txn).set_context(context);
				self.executor.ephemeral_subscribe(&mut txn, query, params, options)
			})
			.map_err(|mut e| {
				e.with_rql(query.to_string());
				e
			})
	}

	#[instrument(name = "engine::durable_subscription_authorize_connect", level = "debug", skip(self))]
	pub fn durable_subscription_authorize_connect(
		&self,
		identity: IdentityId,
		namespace: &str,
		name: &str,
	) -> Result<(), ValueError> {
		self.begin_query(identity).and_then(|mut txn| {
			self.executor.durable_subscription_authorize_connect(&mut txn, namespace, name)
		})
	}

	pub fn register_virtual_table<T: UserVTable>(
		&self,
		namespace_id: NamespaceId,
		name: &str,
		table: T,
	) -> Result<VTableId, ValueError> {
		let catalog = self.catalog();
		let table_id = self.executor.virtual_table_registry.allocate_id();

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
		self.executor.virtual_table_registry.register(def.namespace, def.name.clone(), entry);
		Ok(())
	}
}

fn fail_begin(mut error: ValueError, rql: &str) -> ExecutionResult {
	error.with_rql(rql.to_string());
	ExecutionResult::from_error(error)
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
