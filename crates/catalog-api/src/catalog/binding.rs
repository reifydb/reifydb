// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	binding::{Binding, BindingFormat, BindingProtocol},
	id::{connector::BindingId, object::NamespaceId, routine::ProcedureId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

pub struct BindingToCreate {
	pub namespace: NamespaceId,
	pub name: String,
	pub procedure: ProcedureId,
	pub protocol: BindingProtocol,
	pub format: BindingFormat,
}

pub trait BindingCatalog {
	fn find_binding(&self, txn: &mut Transaction<'_>, id: BindingId) -> Result<Option<Binding>, ValueError>;

	fn find_binding_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Binding>, ValueError>;

	fn list_bindings_for_procedure(
		&self,
		txn: &mut Transaction<'_>,
		procedure_id: ProcedureId,
	) -> Result<Vec<Binding>, ValueError>;

	fn find_binding_by_protocol(
		&self,
		txn: &mut AdminTransaction,
		protocol: &BindingProtocol,
	) -> Result<Option<Binding>, ValueError>;

	fn create_binding(&self, txn: &mut AdminTransaction, to_create: BindingToCreate)
	-> Result<Binding, ValueError>;

	fn list_bindings_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Binding>, ValueError>;

	fn drop_binding(&self, txn: &mut AdminTransaction, id: BindingId) -> Result<(), ValueError>;
}
