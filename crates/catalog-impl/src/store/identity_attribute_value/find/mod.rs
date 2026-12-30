// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::identity::{IdentityAttributeId, IdentityAttributeValue},
	key::identity::IdentityAttributeValueKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{CatalogStore, store::identity_attribute_value::convert_identity_attribute_value};

impl CatalogStore {
	pub(crate) fn find_identity_attribute_value(
		rx: &mut Transaction<'_>,
		identity: IdentityId,
		attribute: IdentityAttributeId,
	) -> Result<Option<IdentityAttributeValue>, ValueError> {
		rx.get(&[IdentityAttributeValueKey::new(identity, attribute).into()])?
			.pop()
			.flatten()
			.map(convert_identity_attribute_value)
			.transpose()
	}

	pub(crate) fn find_identity_attribute_values_for_identity(
		rx: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(IdentityAttributeValueKey::identity_scan(identity), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_identity_attribute_value(multi)?);
		}

		Ok(result)
	}

	pub(crate) fn find_identity_attribute_values_for_attribute(
		rx: &mut Transaction<'_>,
		attribute: IdentityAttributeId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(IdentityAttributeValueKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let value = convert_identity_attribute_value(multi)?;
			if value.attribute == attribute {
				result.push(value);
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
