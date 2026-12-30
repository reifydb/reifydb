// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::NamespaceId, namespace::Namespace};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

#[derive(Debug, Clone)]
pub struct NamespaceToCreate {
	pub namespace_fragment: Option<Fragment>,
	pub name: String,
	pub local_name: String,
	pub parent_id: NamespaceId,
	pub grpc: Option<String>,
	pub token: Option<String>,
}

pub trait NamespaceCatalog {
	fn find_namespace(&self, txn: &mut Transaction<'_>, id: NamespaceId) -> Result<Option<Namespace>, ValueError>;

	fn find_namespace_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Namespace>, ValueError>;

	fn find_namespace_by_segments(
		&self,
		txn: &mut Transaction<'_>,
		segments: &[&str],
	) -> Result<Option<Namespace>, ValueError>;

	fn find_namespace_by_path(
		&self,
		txn: &mut Transaction<'_>,
		path: &str,
	) -> Result<Option<Namespace>, ValueError>;

	fn get_namespace(&self, txn: &mut Transaction<'_>, id: NamespaceId) -> Result<Namespace, ValueError>;

	fn get_namespace_by_name(&self, txn: &mut Transaction<'_>, name: Fragment) -> Result<Namespace, ValueError>;

	fn create_namespace(
		&self,
		txn: &mut AdminTransaction,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError>;

	fn create_namespace_with_id(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError>;

	fn drop_namespace(&self, txn: &mut AdminTransaction, namespace: Namespace) -> Result<(), ValueError>;

	fn list_namespaces_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Namespace>, ValueError>;

	fn update_namespace_grpc(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		grpc: Option<String>,
	) -> Result<(), ValueError>;
}
