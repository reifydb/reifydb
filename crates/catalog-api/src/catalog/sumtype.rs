// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	sumtype::{SumType, SumTypeKind, Variant},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::SumTypeId};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct SumTypeToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub variants: Vec<Variant>,
	pub kind: SumTypeKind,
}

impl SumTypeToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait SumtypeCatalog {
	fn find_sumtype(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<Option<SumType>, ValueError>;

	fn find_sumtype_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<SumType>, ValueError>;

	fn get_sumtype(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<SumType, ValueError>;

	fn enum_name(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<String, ValueError>;

	fn create_sumtype(&self, txn: &mut AdminTransaction, to_create: SumTypeToCreate)
	-> Result<SumType, ValueError>;

	fn drop_sumtype(&self, txn: &mut AdminTransaction, sumtype: SumType) -> Result<(), ValueError>;

	fn list_sumtypes(&self, txn: &mut Transaction<'_>, namespace: NamespaceId) -> Result<Vec<SumType>, ValueError>;
}
