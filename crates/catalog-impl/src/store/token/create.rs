// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::token::{Token, TokenId, TokenKind},
	key::identity::{TokenByValueKey, TokenKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use crate::{
	CatalogStore,
	store::{
		sequence::system::SystemSequence,
		token::{
			shape::{token, token_by_value},
			token_value_hash,
		},
	},
};

impl CatalogStore {
	pub(crate) fn create_token(
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError> {
		Self::insert_token(txn, token, identity, expires_at, created_at, TokenKind::ApiKey)
	}

	pub(crate) fn create_session_token(
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError> {
		Self::insert_token(txn, token, identity, expires_at, created_at, TokenKind::Session)
	}

	fn insert_token(
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
		kind: TokenKind,
	) -> Result<Token, ValueError> {
		let id = SystemSequence::next_token_id(txn)?;

		let mut row = token::allocate();
		token::set_id(&mut row, id);
		token::set_token(&mut row, token);
		token::set_identity(&mut row, identity);
		if let Some(expires) = expires_at {
			token::set_expires_at(&mut row, expires);
		} else {
			token::set_expires_at_none(&mut row);
		}
		token::set_created_at(&mut row, created_at);
		token::set_kind(&mut row, kind);

		txn.set(vec![(TokenKey::new(id).into(), row.freeze().into())])?;
		Self::link_token_value(txn, id, token)?;

		Ok(Token {
			id,
			token: token.to_string(),
			identity,
			expires_at,
			created_at,
			kind,
		})
	}

	pub(crate) fn link_token_value(txn: &mut AdminTransaction, id: TokenId, token: &str) -> Result<(), ValueError> {
		let mut row = token_by_value::allocate();
		token_by_value::set_id(&mut row, id);
		txn.set(vec![(TokenByValueKey::new(token_value_hash(token)).into(), row.freeze().into())])?;
		Ok(())
	}
}
