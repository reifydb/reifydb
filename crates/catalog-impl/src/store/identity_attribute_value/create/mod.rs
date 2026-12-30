// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::value::encode_value;
use reifydb_model::{
	interface::catalog::identity::{IdentityAttributeId, IdentityAttributeValue},
	key::identity::IdentityAttributeValueKey,
	return_internal_error,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, blob::Blob, identity::IdentityId},
};

use crate::{CatalogStore, store::identity_attribute_value::shape::identity_attribute_value};

impl CatalogStore {
	pub(crate) fn set_identity_attribute_value(
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: IdentityAttributeId,
		value: Value,
	) -> Result<IdentityAttributeValue, ValueError> {
		let encoded = match encode_value(&value) {
			Ok(bytes) => bytes,
			Err(e) => return_internal_error!("failed to encode identity attribute value: {}", e),
		};
		let mut row = identity_attribute_value::allocate();
		identity_attribute_value::set_identity(&mut row, identity);
		identity_attribute_value::set_attribute(&mut row, attribute);
		identity_attribute_value::set_value(&mut row, &Blob::new(encoded));

		txn.set(vec![(IdentityAttributeValueKey::new(identity, attribute).into(), row.freeze().into())])?;

		Ok(IdentityAttributeValue {
			identity,
			attribute,
			value,
		})
	}
}

#[cfg(test)]
mod tests;
