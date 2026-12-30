// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::token::{Token, TokenId};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

pub trait TokenCatalog {
	fn create_token(
		&self,
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError>;

	fn create_session_token(
		&self,
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError>;

	fn find_token_by_value(&self, txn: &mut Transaction<'_>, value: &str) -> Result<Option<Token>, ValueError>;

	fn drop_token(&self, txn: &mut AdminTransaction, id: TokenId) -> Result<(), ValueError>;

	fn drop_tokens_by_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError>;

	fn drop_session_tokens_by_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<(), ValueError>;

	fn drop_expired_tokens(&self, txn: &mut AdminTransaction, now: DateTime) -> Result<(), ValueError>;
}
