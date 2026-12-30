// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::interface::catalog::token::{Token, TokenId};
use reifydb_value::{error::ValueError, fragment::Fragment};
use sha2::{Digest, Sha256};

use crate::store::token::shape::token;

pub mod create;
pub mod drop;
pub mod find;
pub mod shape;

pub(crate) fn token_value_hash(value: &str) -> Vec<u8> {
	Sha256::digest(value.as_bytes()).to_vec()
}

pub(crate) fn token_not_found(id: TokenId) -> ValueError {
	CatalogError::NotFound {
		kind: CatalogObjectKind::Token,
		namespace: "system".to_string(),
		name: id.to_string(),
		fragment: Fragment::None,
	}
	.into()
}

pub(crate) fn convert_token<K>(multi: MultiVersionRow<K>) -> Result<Token, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let id = token::get_id(&bytes);
	let token_value = token::get_token(&bytes).to_string();
	let identity = token::get_identity(&bytes);
	let expires_at = token::try_get_expires_at(&bytes);
	let created_at = token::get_created_at(&bytes);
	let kind = token::get_kind(&bytes);

	Ok(Token {
		id,
		token: token_value,
		identity,
		expires_at,
		created_at,
		kind,
	})
}

#[cfg(test)]
mod tests;
