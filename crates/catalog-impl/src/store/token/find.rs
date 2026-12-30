// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::token::Token,
	key::identity::{TokenByValueKey, TokenKey},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use subtle::ConstantTimeEq;

use crate::{
	CatalogStore,
	store::token::{
		convert_token,
		shape::{token, token_by_value},
		token_not_found, token_value_hash,
	},
};

impl CatalogStore {
	pub(crate) fn find_token_by_value(rx: &mut Transaction<'_>, value: &str) -> Result<Option<Token>, ValueError> {
		let Some(link) = rx.get(&[TokenByValueKey::new(token_value_hash(value)).into()])?.pop().flatten()
		else {
			return Ok(None);
		};
		let id = token_by_value::get_id(EncodedCatalogRow::view(&link.bytes));

		let Some(multi) = rx.get(&[TokenKey::new(id).into()])?.pop().flatten() else {
			return Err(token_not_found(id));
		};
		let stored_token = token::get_token(EncodedCatalogRow::view(&multi.bytes));
		if !bool::from(stored_token.as_bytes().ct_eq(value.as_bytes())) {
			return Err(token_not_found(id));
		}

		Ok(Some(convert_token(multi)?))
	}
}
