// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::NamespaceId, sink::Sink};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct SinkToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub source_namespace: NamespaceId,
	pub source_name: String,
	pub connector: String,
	pub config: Vec<(String, String)>,
}

impl SinkToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait SinkCatalog {
	fn find_sink_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Sink>, ValueError>;

	fn create_sink(&self, txn: &mut AdminTransaction, to_create: SinkToCreate) -> Result<Sink, ValueError>;

	fn drop_sink(&self, txn: &mut AdminTransaction, sink: Sink) -> Result<(), ValueError>;

	fn list_sinks_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Sink>, ValueError>;
}
