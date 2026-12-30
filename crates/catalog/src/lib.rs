// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::interface::{
	catalog::token::{Token, TokenId},
	version::{ComponentType, HasVersion, SystemVersion},
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};
pub mod bootstrap;
pub mod cache;
pub mod catalog;
pub mod completeness;
pub mod error;
pub mod interceptor;
pub mod row_sequence;
pub mod store;
pub mod system;
pub mod test_utils;
pub mod vtable;

pub struct CatalogStore;

pub fn create_token(
	txn: &mut AdminTransaction,
	token: &str,
	identity: IdentityId,
	expires_at: Option<DateTime>,
	created_at: DateTime,
) -> Result<Token, ValueError> {
	CatalogStore::create_token(txn, token, identity, expires_at, created_at)
}

pub fn create_session_token(
	txn: &mut AdminTransaction,
	token: &str,
	identity: IdentityId,
	expires_at: Option<DateTime>,
	created_at: DateTime,
) -> Result<Token, ValueError> {
	CatalogStore::create_session_token(txn, token, identity, expires_at, created_at)
}

pub fn find_token_by_value(txn: &mut Transaction<'_>, value: &str) -> Result<Option<Token>, ValueError> {
	CatalogStore::find_token_by_value(txn, value)
}

pub fn drop_token(txn: &mut AdminTransaction, id: TokenId) -> Result<(), ValueError> {
	CatalogStore::drop_token(txn, id)
}

pub fn drop_tokens_by_identity(txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError> {
	CatalogStore::drop_tokens_by_identity(txn, identity)
}

pub fn drop_session_tokens_by_identity(txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError> {
	CatalogStore::drop_session_tokens_by_identity(txn, identity)
}

pub fn drop_expired_tokens(txn: &mut AdminTransaction, now: DateTime) -> Result<(), ValueError> {
	CatalogStore::drop_expired_tokens(txn, now)
}

pub struct CatalogVersion;

impl HasVersion for CatalogVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Database catalog and metadata management module".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
