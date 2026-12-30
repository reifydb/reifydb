// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::token::TokenCatalog;
use reifydb_model::interface::catalog::token::{Token, TokenId};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use crate::{CatalogStore, catalog::CatalogImpl};

impl TokenCatalog for CatalogImpl {
	fn create_token(
		&self,
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError> {
		CatalogStore::create_token(txn, token, identity, expires_at, created_at)
	}

	fn create_session_token(
		&self,
		txn: &mut AdminTransaction,
		token: &str,
		identity: IdentityId,
		expires_at: Option<DateTime>,
		created_at: DateTime,
	) -> Result<Token, ValueError> {
		CatalogStore::create_session_token(txn, token, identity, expires_at, created_at)
	}

	fn find_token_by_value(&self, txn: &mut Transaction<'_>, value: &str) -> Result<Option<Token>, ValueError> {
		CatalogStore::find_token_by_value(txn, value)
	}

	fn drop_token(&self, txn: &mut AdminTransaction, id: TokenId) -> Result<(), ValueError> {
		CatalogStore::drop_token(txn, id)
	}

	fn drop_tokens_by_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError> {
		CatalogStore::drop_tokens_by_identity(txn, identity)
	}

	fn drop_session_tokens_by_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<(), ValueError> {
		CatalogStore::drop_session_tokens_by_identity(txn, identity)
	}

	fn drop_expired_tokens(&self, txn: &mut AdminTransaction, now: DateTime) -> Result<(), ValueError> {
		CatalogStore::drop_expired_tokens(txn, now)
	}
}
