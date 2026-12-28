// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_auth::service::AuthService;
use reifydb_sub_server::auth::is_token_revoked;
use reifydb_value::value::identity::IdentityId;
use tracing::error;

use crate::ws::close::CloseReason;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Login {
	pub identity: IdentityId,
	token: Option<String>,
}

impl Login {
	pub fn new(auth: &AuthService, token: Option<String>) -> Result<Self, CloseReason> {
		let Some(token) = token else {
			return Ok(Self {
				identity: IdentityId::anonymous(),
				token: None,
			});
		};
		match auth.validate_token(&token) {
			Ok(Some(session)) => Ok(Self {
				identity: session.identity,
				token: Some(token),
			}),
			Ok(None) => Err(CloseReason::Forbidden),
			Err(error) => {
				error!("token validation could not reach storage, rejecting the login: {error}");
				Err(CloseReason::Forbidden)
			}
		}
	}

	pub fn is_valid(&self, auth: &AuthService) -> bool {
		!is_token_revoked(auth, self.token.as_deref())
			.unwrap_or_else(|error| panic!("a graphql websocket could not check its token: {error}"))
	}
}
