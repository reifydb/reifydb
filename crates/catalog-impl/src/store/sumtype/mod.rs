// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	sumtype::{SumType, SumTypeKind, Variant},
};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};
use serde_json::from_str;

use self::shape::sumtype;

pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod list;
pub(crate) mod shape;

pub(crate) fn sumtype_from_bytes(bytes: &EncodedCatalogRow) -> Result<SumType, ValueError> {
	let id = SumTypeId(sumtype::get_id(bytes));
	let namespace = NamespaceId(sumtype::get_namespace(bytes));
	let name = sumtype::get_name(bytes).to_string();
	let variants: Vec<Variant> =
		from_str(sumtype::get_variants_json(bytes)).map_err(|e| CatalogError::SumTypeCorrupt {
			id,
			reason: e.to_string(),
		})?;
	let kind = match sumtype::get_kind(bytes) {
		0 => SumTypeKind::Enum,
		1 => SumTypeKind::Event,
		other => {
			return Err(CatalogError::SumTypeCorrupt {
				id,
				reason: format!("unknown kind {}", other),
			}
			.into());
		}
	};

	Ok(SumType {
		id,
		namespace,
		name,
		variants,
		kind,
	})
}

#[cfg(test)]
mod tests;
