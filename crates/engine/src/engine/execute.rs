// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::{
	catalog::name::QualifiedName,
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
#[cfg(feature = "column")]
use reifydb_transaction::transaction::ScanLayout;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions,
	value::{constraint::TypeConstraint, identity::IdentityId},
};
use tracing::instrument;

use crate::{
	engine::StandardEngine,
	vm::{Admin, Command, Query},
};

impl StandardEngine {
	#[instrument(name = "engine::admin_as", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn admin_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		RetryStrategy::default().execute(self.rng(), rql, || self.admin_once(identity, rql, params.clone()))
	}

	fn admin_once(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		if let Some(e) = self.reject_request(identity) {
			return ExecutionResult::from_error(e);
		}
		let mut txn = match self.begin_admin(identity) {
			Ok(t) => t,
			Err(mut e) => {
				e.with_rql(rql.to_string());
				return ExecutionResult::from_error(e);
			}
		};
		let mut outcome = self.executor.admin(
			&mut txn,
			Admin {
				rql,
				params,
			},
		);
		strip_unnamed_system_columns(&mut outcome);
		self.commit_admin(&mut txn, &mut outcome, rql);
		self.annotate_rql(&mut outcome, rql);
		outcome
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
		if let Some(ref mut e) = outcome.error {
			e.with_rql(rql.to_string());
		}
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
		RetryStrategy::default().execute(self.rng(), rql, || self.command_once(identity, rql, params.clone()))
	}

	fn command_once(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		if let Some(e) = self.reject_request(identity) {
			return ExecutionResult::from_error(e);
		}
		let mut txn = match self.begin_command(identity) {
			Ok(t) => t,
			Err(mut e) => {
				e.with_rql(rql.to_string());
				return ExecutionResult::from_error(e);
			}
		};
		let mut outcome = self.executor.command(
			&mut txn,
			Command {
				rql,
				params,
			},
		);
		strip_unnamed_system_columns(&mut outcome);
		self.commit_command(&mut txn, &mut outcome, rql);
		self.annotate_rql(&mut outcome, rql);
		outcome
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
		let mut txn = match self.begin_query(identity) {
			Ok(t) => t,
			Err(mut e) => {
				e.with_rql(rql.to_string());
				return ExecutionResult::from_error(e);
			}
		};
		let mut outcome = self.executor.query(
			&mut txn,
			Query {
				rql,
				params,
			},
		);
		strip_unnamed_system_columns(&mut outcome);
		if let Some(ref mut e) = outcome.error {
			e.with_rql(rql.to_string());
		}
		outcome
	}

	#[cfg(feature = "column")]
	#[instrument(name = "engine::query_column_as", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn query_column_as(&self, identity: IdentityId, rql: &str, params: Params) -> ExecutionResult {
		let mut txn = match self.begin_query(identity) {
			Ok(t) => t,
			Err(mut e) => {
				e.with_rql(rql.to_string());
				return ExecutionResult::from_error(e);
			}
		};
		txn.layout = ScanLayout::Column;
		let mut outcome = self.executor.query(
			&mut txn,
			Query {
				rql,
				params,
			},
		);
		strip_unnamed_system_columns(&mut outcome);
		if let Some(ref mut e) = outcome.error {
			e.with_rql(rql.to_string());
		}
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

	pub fn register_virtual_table<T: UserVTable>(
		&self,
		namespace_id: NamespaceId,
		name: &str,
		table: T,
	) -> Result<VTableId, ValueError> {
		let catalog = self.catalog();
		let table_id = self.executor.virtual_table_registry.allocate_id();

		let table_columns = table.vtable();
		if name == "current"
			&& let Some(column) = table_columns.iter().find(|column| column.kind == MetricKind::Counter)
		{
			return Err(error!(internal!(
				"virtual table '{}' in namespace {:?} declares column '{}' with kind Counter; a table named 'current' may only publish levels, deltas, cumulatives and distributions",
				name,
				namespace_id,
				column.name
			)));
		}
		let columns = convert_vtable_user_columns_to_columns(&table_columns);

		let def = Arc::new(VTable {
			id: table_id,
			namespace: namespace_id,
			name: name.to_string(),
			columns,
		});

		let mut query = self.begin_query(IdentityId::system())?;
		catalog.reject_name_taken(
			&mut Transaction::Query(&mut query),
			QualifiedName {
				namespace: namespace_id,
				name: &Fragment::internal(name),
			},
			NameKind::VirtualTable,
		)?;
		catalog.register_vtable_user(def.clone())?;

		let data_fn: UserVTableDataFunction = Arc::new(move |_params| table.get());

		let entry = UserVTableEntry {
			def: def.clone(),
			data_fn,
		};
		self.executor.virtual_table_registry.register(namespace_id, name.to_string(), entry);
		Ok(table_id)
	}
}

fn convert_vtable_user_columns_to_columns(columns: &[UserVTableColumn]) -> Vec<Column> {
	columns.iter()
		.enumerate()
		.map(|(idx, col)| {
			let constraint = TypeConstraint::unconstrained(col.data_type.clone());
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
