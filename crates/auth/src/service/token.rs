// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::{interface::auth::AuthStep, retry::RetryStrategy};
use reifydb_model::interface::catalog::token::{Token, TokenId, TokenKind};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use super::AuthService;

impl AuthService {
	pub fn validate_token(&self, token: &str) -> Result<Option<Token>, ValueError> {
		let mut txn = self.engine.begin_query()?;

		if let Some(def) =
			self.engine.catalog().find_token_by_value(&mut Transaction::Query(&mut txn), token)?
		{
			if let Some(expires_at) = def.expires_at
				&& expires_at < self.now()?
			{
				return Ok(None);
			}

			let catalog = self.engine.catalog();
			let enabled = catalog
				.find_identity(&mut Transaction::Query(&mut txn), def.identity)?
				.is_some_and(|identity| identity.enabled);
			if !enabled {
				return Ok(None);
			}

			return Ok(Some(def));
		}

		self.validate_catalog_token(token)
	}

	fn validate_catalog_token(&self, token: &str) -> Result<Option<Token>, ValueError> {
		let Some(provider) = self.auth_registry.get("token") else {
			return Ok(None);
		};

		let mut txn = self.engine.begin_query()?;
		let catalog = self.engine.catalog();

		let auths = catalog.list_authentications_by_method(&mut Transaction::Query(&mut txn), "token")?;

		let creds = HashMap::from([("token".to_string(), token.to_string())]);

		for auth in auths {
			if let Ok(AuthStep::Authenticated) = provider.authenticate(&auth.properties, &creds)
				&& let Some(ident) =
					catalog.find_identity(&mut Transaction::Query(&mut txn), auth.identity)?
				&& ident.enabled
			{
				return Ok(Some(Token {
					id: 0,
					token: token.to_string(),
					identity: ident.id,
					expires_at: None,
					created_at: DateTime::default(),
					kind: TokenKind::ApiKey,
				}));
			}
		}

		Ok(None)
	}

	pub fn revoke_token(&self, token: &str) -> Result<bool, ValueError> {
		let Some(def) = self.find_token(token)? else {
			return Ok(false);
		};
		self.drop_and_commit(def.id)?;
		Ok(true)
	}

	pub fn end_session(&self, token: &str) -> Result<bool, ValueError> {
		let Some(def) = self.find_token(token)? else {
			return Ok(false);
		};
		if def.kind == TokenKind::ApiKey {
			return Ok(true);
		}
		self.drop_and_commit(def.id)?;
		Ok(true)
	}

	#[inline]
	fn find_token(&self, token: &str) -> Result<Option<Token>, ValueError> {
		let mut txn = self.engine.begin_query()?;
		self.engine.catalog().find_token_by_value(&mut Transaction::Query(&mut txn), token)
	}

	#[inline]
	fn drop_and_commit(&self, id: TokenId) -> Result<(), ValueError> {
		RetryStrategy::default().retry(&self.rng, "auth::drop_token", || {
			let mut admin = self.engine.begin_admin()?;
			self.engine.catalog().drop_token(&mut admin, id)?;
			admin.commit()?;
			Ok(())
		})
	}

	pub fn revoke_all(&self, identity: IdentityId) -> Result<(), ValueError> {
		RetryStrategy::default().retry(&self.rng, "auth::revoke_all", || {
			let mut admin = self.engine.begin_admin()?;
			self.engine.catalog().drop_tokens_by_identity(&mut admin, identity)?;
			admin.commit()?;
			Ok(())
		})
	}

	pub fn cleanup_expired(&self) -> Result<(), ValueError> {
		self.challenges.cleanup_expired();

		RetryStrategy::default().retry(&self.rng, "auth::cleanup_expired", || {
			let mut admin = self.engine.begin_admin()?;
			self.engine.catalog().drop_expired_tokens(&mut admin, self.now()?)?;
			admin.commit()?;
			Ok(())
		})
	}
}
