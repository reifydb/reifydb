// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::{
	catalog::{Catalog, name::QualifiedName},
	error::NameKind,
	vtable::{
		tables::UserVTableDataFunction,
		user::{UserVTable, UserVTableColumn, registry::UserVTableEntry},
	},
};
use reifydb_core::{
	execution::ExecutionResult,
	interface::catalog::{
		column::{Column, ColumnIndex},
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
		id::{column::ColumnId, object::NamespaceId},
		vtable::{VTable, VTableId},
	},
	internal,
	metrics::sample::MetricKind,
	retry::RetryStrategy,
};
use reifydb_transaction::transaction::{
	Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction,
};
use reifydb_value::{
	error, error::ValueError, fragment::Fragment, params::Params, reifydb_assertions, value::identity::IdentityId,
};
use tracing::instrument;

use crate::{
	engine::StandardEngine,
	vm::{Admin, Command, Query},
};

struct Request<'a> {
	engine: &'a StandardEngine,
	identity: IdentityId,
	rql: &'a str,
	params: Params,
}

impl Request<'_> {
	fn admin_once(&self) -> ExecutionResult {
		if let Some(error) = self.engine.reject_request(self.identity) {
			return ExecutionResult::from_error(error);
		}
		match self.engine.begin_admin(self.identity) {
			Ok(transaction) => self.run_admin(transaction),
			Err(error) => fail_begin(error, self.rql),
		}
	}

	fn run_admin(&self, mut transaction: AdminTransaction) -> ExecutionResult {
		let params = self.params.clone();
		let admin = Admin {
			rql: self.rql,
			params,
		};
		let mut outcome = self.engine.executor.admin(&mut transaction, admin);
		strip_unnamed_system_columns(&mut outcome);
		self.engine.commit_admin(&mut transaction, &mut outcome, self.rql);
		self.engine.annotate_rql(&mut outcome, self.rql);
		outcome
	}

	fn command_once(&self) -> ExecutionResult {
		if let Some(error) = self.engine.reject_request(self.identity) {
			return ExecutionResult::from_error(error);
		}
		match self.engine.begin_command(self.identity) {
			Ok(transaction) => self.run_command(transaction),
			Err(error) => fail_begin(error, self.rql),
		}
	}

	fn run_command(&self, mut transaction: CommandTransaction) -> ExecutionResult {
		let params = self.params.clone();
		let command = Command {
			rql: self.rql,
			params,
		};
		let mut outcome = self.engine.executor.command(&mut transaction, command);
		strip_unnamed_system_columns(&mut outcome);
		self.engine.commit_command(&mut transaction, &mut outcome, self.rql);
		self.engine.annotate_rql(&mut outcome, self.rql);
		outcome
	}
}

impl StandardEngine {
	#[instrument(name = "engine::admin_as", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn admin_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		let request = Request {
			engine: self,
			identity,
			rql,
			params,
		};
		RetryStrategy::default().execute(self.rng(), rql, || request.admin_once())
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

	#[inline]
	fn commit_admin(&self, txn: &mut AdminTransaction, outcome: &mut ExecutionResult, rql: &str) {
		if outcome.is_ok()
			&& let Err(mut e) = txn.commit()
		{
			e.with_rql(rql.to_string());
			outcome.error = Some(e);
		}
	}

	fn annotate_rql(&self, outcome: &mut ExecutionResult, rql: &str) {
		attach_rql(outcome, rql);
		reifydb_assertions! {
			let annotated = outcome.error.as_ref().map(|e| e.rql.is_some());
			assert!(
				annotated != Some(false),
				"annotate_rql is the single catch-all that attaches the originating query to every error leaving admin_as/command_as; an error reaching the user with rql=None (annotated={:?}) would render a diagnostic with no source query, defeating user-facing error reporting",
				annotated
			);
		}
	}

	#[instrument(name = "engine::command_as", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn command_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		let request = Request {
			engine: self,
			identity,
			rql,
			params,
		};
		RetryStrategy::default().execute(self.rng(), rql, || request.command_once())
	}

	#[inline]
	fn commit_command(&self, txn: &mut CommandTransaction, outcome: &mut ExecutionResult, rql: &str) {
		if outcome.is_ok()
			&& let Err(mut e) = txn.commit()
		{
			e.with_rql(rql.to_string());
			outcome.error = Some(e);
		}
	}

	#[instrument(name = "engine::query_as", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn query_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		match self.begin_query(identity) {
			Ok(transaction) => self.run_query(transaction, rql, params),
			Err(error) => fail_begin(error, rql),
		}
	}

	fn run_query(&self, mut transaction: QueryTransaction, rql: &str, params: Params) -> ExecutionResult {
		let query = Query {
			rql,
			params,
		};
		let mut outcome = self.executor.query(&mut transaction, query);
		strip_unnamed_system_columns(&mut outcome);
		attach_rql(&mut outcome, rql);
		outcome
	}

	#[instrument(name = "engine::ephemeral_subscribe_as", level = "debug", skip(self, params, options), fields(query = %query))]
	pub fn ephemeral_subscribe_as(
		&self,
		identity: IdentityId,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		self.begin_query(identity)
			.and_then(|mut txn| self.executor.ephemeral_subscribe(&mut txn, query, params, options))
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
		let def = build_vtable(table_id, namespace_id, name, &table_columns);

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

fn attach_rql(outcome: &mut ExecutionResult, rql: &str) {
	if let Some(ref mut error) = outcome.error {
		error.with_rql(rql.to_string());
	}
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

fn build_vtable(id: VTableId, namespace: NamespaceId, name: &str, columns: &[UserVTableColumn]) -> Arc<VTable> {
	let columns = convert_vtable_user_columns_to_columns(columns);
	let name = name.to_string();
	let def = VTable {
		id,
		namespace,
		name,
		columns,
	};
	Arc::new(def)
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

fn convert_vtable_user_columns_to_columns(columns: &[UserVTableColumn]) -> Vec<Column> {
	columns.iter()
		.enumerate()
		.map(|(idx, col)| {
			let constraint = col.type_constraint();
			Column {
				id: ColumnId(idx as u64),
				name: col.name.clone(),
				constraint,
				properties: vec![],
				index: ColumnIndex(idx as u8),
				auto_increment: false,
				dictionary_id: None,
			}
		})
		.collect()
}

fn strip_unnamed_system_columns(outcome: &mut ExecutionResult) {
	if let Err(e) = outcome.strip_unnamed_system_columns() {
		outcome.frames.clear();
		outcome.named_system_columns.clear();
		outcome.error = Some(e);
	}
}
