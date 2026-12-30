// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::NamespaceId, source::Source};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct SourceToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub connector: String,
	pub config: Vec<(String, String)>,
	pub target_namespace: NamespaceId,
	pub target_name: String,
}

impl SourceToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait SourceCatalog {
	fn find_source_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Source>, ValueError>;

	fn create_source(&self, txn: &mut AdminTransaction, to_create: SourceToCreate) -> Result<Source, ValueError>;

	fn drop_source(&self, txn: &mut AdminTransaction, source: Source) -> Result<(), ValueError>;

	fn list_sources_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Source>, ValueError>;
}
