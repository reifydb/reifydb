// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	handler::Handler,
	id::{object::NamespaceId, routine::HandlerId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::VariantRef};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct HandlerToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub variant: VariantRef,
	pub body_source: String,
}

impl HandlerToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait HandlerCatalog {
	fn find_handler_by_id(&self, txn: &mut Transaction<'_>, id: HandlerId) -> Result<Option<Handler>, ValueError>;

	fn find_handler_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Handler>, ValueError>;

	fn drop_handler(&self, txn: &mut AdminTransaction, id: HandlerId) -> Result<(), ValueError>;

	fn create_handler(&self, txn: &mut AdminTransaction, to_create: HandlerToCreate)
	-> Result<Handler, ValueError>;
}
