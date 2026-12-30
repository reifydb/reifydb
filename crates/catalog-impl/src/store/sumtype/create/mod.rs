// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		id::object::NamespaceId,
		sumtype::{SumType, SumTypeKind},
	},
	key::{catalog::object::SumTypeKey, namespace::NamespaceSumTypeKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};
use serde_json::to_string;

use super::shape::{sumtype as sumtype_shape, sumtype_namespace};
use crate::{CatalogStore, store::sequence::system::SystemSequence};

#[derive(Debug, Clone)]
pub struct SumTypeToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub def: SumType,
}

impl CatalogStore {
	pub(crate) fn create_sumtype(
		txn: &mut AdminTransaction,
		to_create: SumTypeToCreate,
	) -> Result<SumType, ValueError> {
		let namespace_id = to_create.namespace;

		if let Some(_existing) = CatalogStore::find_sumtype_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			to_create.name.text(),
		)? {
			let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
			return Err(CatalogError::AlreadyExists {
				kind: match to_create.def.kind {
					SumTypeKind::Event => CatalogObjectKind::Event,
					SumTypeKind::Enum => CatalogObjectKind::Enum,
				},
				namespace: namespace.name().to_string(),
				name: to_create.name.text().to_string(),
				fragment: to_create.name.clone(),
			}
			.into());
		}

		let sumtype_id = SystemSequence::next_sumtype_id(txn)?;

		let variants_json = to_string(&to_create.def.variants).expect("failed to serialize variants");

		let mut row = sumtype_shape::allocate();
		sumtype_shape::set_id(&mut row, u64::from(sumtype_id));
		sumtype_shape::set_namespace(&mut row, u64::from(namespace_id));
		sumtype_shape::set_name(&mut row, to_create.name.text());
		sumtype_shape::set_variants_json(&mut row, &variants_json);
		sumtype_shape::set_kind(&mut row, to_create.def.kind as u8);

		txn.set(vec![(SumTypeKey::new(sumtype_id).into(), row.freeze().into())])?;

		let mut ns_row = sumtype_namespace::allocate();
		sumtype_namespace::set_id(&mut ns_row, u64::from(sumtype_id));
		sumtype_namespace::set_name(&mut ns_row, to_create.name.text());

		txn.set(vec![(NamespaceSumTypeKey::new(namespace_id, sumtype_id).into(), ns_row.freeze().into())])?;

		CatalogStore::get_sumtype(&mut Transaction::Admin(&mut *txn), sumtype_id)
	}
}

#[cfg(test)]
pub mod tests;
