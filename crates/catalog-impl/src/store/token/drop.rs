// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::token::{TokenId, TokenKind},
	key::identity::{TokenByValueKey, TokenKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use crate::{
	CatalogStore,
	store::token::{shape::token, token_not_found, token_value_hash},
};

impl CatalogStore {
	pub(crate) fn drop_token(txn: &mut AdminTransaction, id: TokenId) -> Result<(), ValueError> {
		let Some(multi) = txn.get(&[TokenKey::new(id).into()])?.pop().flatten() else {
			return Err(token_not_found(id));
		};
		let hash = token_value_hash(token::get_token(EncodedCatalogRow::view(&multi.bytes)));
		Self::remove_token(txn, id, hash)
	}

	fn remove_token(txn: &mut AdminTransaction, id: TokenId, hash: Vec<u8>) -> Result<(), ValueError> {
		txn.remove(vec![(TokenKey::new(id).into(), None), (TokenByValueKey::new(hash).into(), None)])?;
		Ok(())
	}

	pub(crate) fn drop_tokens_by_identity(
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<(), ValueError> {
		Self::drop_identity_tokens_where(txn, identity, |_| true)
	}

	pub(crate) fn drop_session_tokens_by_identity(
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<(), ValueError> {
		Self::drop_identity_tokens_where(txn, identity, |kind| kind == TokenKind::Session)
	}

	fn drop_identity_tokens_where(
		txn: &mut AdminTransaction,
		identity: IdentityId,
		drops_kind: impl Fn(TokenKind) -> bool,
	) -> Result<(), ValueError> {
		let mut to_remove = Vec::new();
		{
			let stream = txn.range(TokenKey::full_scan(), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				let row = EncodedCatalogRow::view(&multi.bytes);
				if token::get_identity(row) == identity && drops_kind(token::get_kind(row)) {
					to_remove.push((token::get_id(row), token_value_hash(token::get_token(row))));
				}
			}
		}

		for (id, hash) in to_remove {
			Self::remove_token(txn, id, hash)?;
		}

		Ok(())
	}

	pub(crate) fn drop_expired_tokens(txn: &mut AdminTransaction, now: DateTime) -> Result<(), ValueError> {
		let mut to_remove = Vec::new();
		{
			let stream = txn.range(TokenKey::full_scan(), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				if let Some(expires_at) =
					token::try_get_expires_at(EncodedCatalogRow::view(&multi.bytes))
					&& expires_at < now
				{
					let row = EncodedCatalogRow::view(&multi.bytes);
					to_remove.push((token::get_id(row), token_value_hash(token::get_token(row))));
				}
			}
		}

		for (id, hash) in to_remove {
			Self::remove_token(txn, id, hash)?;
		}

		Ok(())
	}
}
