// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::interface::catalog::authentication::Authentication;
use reifydb_value::error::ValueError;
use serde_json::from_str;

use crate::store::authentication::shape::authentication;

pub mod create;
pub mod drop;
pub mod find;
pub mod list;
pub mod shape;

pub(crate) fn convert_authentication<K>(multi: MultiVersionRow<K>) -> Result<Authentication, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let id = authentication::get_id(&bytes);
	let identity = authentication::get_identity(&bytes);
	let method = authentication::get_method(&bytes).to_string();
	let properties_json = authentication::get_properties(&bytes).to_string();

	let properties: BTreeMap<String, String> =
		from_str(&properties_json).map_err(|e| CatalogError::AuthenticationProperties {
			id,
			reason: e.to_string(),
		})?;

	Ok(Authentication {
		id,
		identity,
		method,
		properties,
	})
}

#[cfg(test)]
mod tests;
