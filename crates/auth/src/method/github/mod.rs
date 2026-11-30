// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_core::interface::auth::{AuthStep, AuthenticationProvider, MethodSettingError};
use reifydb_runtime::context::rng::Rng;
use reifydb_value::error::ValueError;
use subtle::ConstantTimeEq;

use crate::error::GithubError;

const GITHUB_METHOD_KEYS: [&str; 2] = ["client_id", "redirect_uri"];

pub struct GithubProvider {
	client_secret: Option<String>,
}

impl GithubProvider {
	pub fn new(client_secret: Option<String>) -> Self {
		Self {
			client_secret,
		}
	}
}

impl AuthenticationProvider for GithubProvider {
	fn method(&self) -> &str {
		"github"
	}

	fn configure_method(
		&self,
		props: &BTreeMap<String, String>,
	) -> Result<BTreeMap<String, String>, MethodSettingError> {
		if let Some(key) = props.keys().find(|key| !GITHUB_METHOD_KEYS.contains(&key.as_str())) {
			return Err(MethodSettingError::Unknown {
				key: key.clone(),
			});
		}
		if let Some(key) = GITHUB_METHOD_KEYS.iter().find(|key| !props.contains_key(**key)) {
			return Err(MethodSettingError::Missing {
				key: key.to_string(),
			});
		}
		if self.client_secret.is_none() {
			return Err(MethodSettingError::HostSecretMissing {
				key: "client_secret".to_string(),
			});
		}
		Ok(props.clone())
	}

	fn can_promote_guest(&self) -> bool {
		true
	}

	fn create(&self, _rng: &Rng, config: &HashMap<String, String>) -> Result<BTreeMap<String, String>, ValueError> {
		let user_id = config.get("user_id").ok_or_else(|| ValueError::from(GithubError::MissingUserId))?;

		if user_id.is_empty() || !user_id.bytes().all(|b| b.is_ascii_digit()) {
			return Err(ValueError::from(GithubError::InvalidUserId {
				reason: "expected the numeric github account id".to_string(),
			}));
		}

		let mut properties = BTreeMap::from([("user_id".to_string(), user_id.clone())]);
		if let Some(login) = config.get("login") {
			properties.insert("login".to_string(), login.clone());
		}
		Ok(properties)
	}

	fn authenticate(
		&self,
		stored: &BTreeMap<String, String>,
		credentials: &HashMap<String, String>,
	) -> Result<AuthStep, ValueError> {
		let stored_id = stored.get("user_id").ok_or_else(|| ValueError::from(GithubError::MissingUserId))?;

		let Some(verified_id) = credentials.get("github_user_id") else {
			return Ok(AuthStep::Failed);
		};

		if stored_id.as_bytes().ct_eq(verified_id.as_bytes()).into() {
			Ok(AuthStep::Authenticated)
		} else {
			Ok(AuthStep::Failed)
		}
	}
}

#[cfg(test)]
mod tests;
