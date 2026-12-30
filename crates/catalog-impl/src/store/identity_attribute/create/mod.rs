// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::{typeinfo::encode_value_type, writer::Writer};
use reifydb_model::{interface::catalog::identity::IdentityAttribute, key::identity::IdentityAttributeKey};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{blob::Blob, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{identity_attribute::shape::identity_attribute, sequence::system::SystemSequence},
};

impl CatalogStore {
	pub(crate) fn create_identity_attribute(
		txn: &mut AdminTransaction,
		name: &str,
		value_type: ValueType,
	) -> Result<IdentityAttribute, ValueError> {
		if (Self::find_identity_attribute_by_name(&mut Transaction::Admin(&mut *txn), name)?).is_some() {
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::IdentityAttribute,
				namespace: "system".to_string(),
				name: name.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}

		let attribute_id = SystemSequence::next_identity_attribute_id(txn)?;

		let mut row = identity_attribute::allocate();
		identity_attribute::set_id(&mut row, attribute_id);
		identity_attribute::set_name(&mut row, name);
		let mut value_type_bytes = Vec::new();
		encode_value_type(&mut Writer::new(&mut value_type_bytes), &value_type).unwrap_or_else(|error| {
			panic!("identity attribute type {value_type} cannot be encoded: {error}")
		});
		identity_attribute::set_value_type(&mut row, &Blob::from(value_type_bytes));

		txn.set(vec![(IdentityAttributeKey::new(attribute_id).into(), row.freeze().into())])?;

		Ok(IdentityAttribute {
			id: attribute_id,
			name: name.to_string(),
			value_type,
		})
	}
}

#[cfg(test)]
mod tests;
