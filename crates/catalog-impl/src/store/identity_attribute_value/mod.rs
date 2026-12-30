// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{row::catalog::EncodedCatalogRow, value::decode_value};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{interface::catalog::identity::IdentityAttributeValue, return_internal_error};
use reifydb_value::error::ValueError;

use crate::store::identity_attribute_value::shape::identity_attribute_value;

pub mod create;
pub mod drop;
pub mod find;
pub mod list;
pub mod shape;

pub(crate) fn convert_identity_attribute_value<K>(
	multi: MultiVersionRow<K>,
) -> Result<IdentityAttributeValue, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let identity = identity_attribute_value::get_identity(&bytes);
	let attribute = identity_attribute_value::get_attribute(&bytes);
	let blob = identity_attribute_value::get_value(&bytes);
	let value = match decode_value(blob.as_bytes()) {
		Ok(value) => value,
		Err(e) => return_internal_error!("failed to decode identity attribute value: {}", e),
	};

	Ok(IdentityAttributeValue {
		identity,
		attribute,
		value,
	})
}
