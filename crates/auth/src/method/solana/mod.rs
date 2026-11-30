// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use bs58::decode as bs58_decode;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use reifydb_core::interface::auth::{AuthStep, AuthenticationProvider};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::error::SolanaError;

pub const SIGNED_MESSAGE_MISMATCH: &str = "signed message does not match the issued challenge";

pub struct SolanaProvider {
	clock: Clock,
	rng: Rng,
}

impl SolanaProvider {
	pub fn new(clock: Clock, rng: Rng) -> Self {
		Self {
			clock,
			rng,
		}
	}
}

impl AuthenticationProvider for SolanaProvider {
	fn method(&self) -> &str {
		"solana"
	}

	fn can_promote_guest(&self) -> bool {
		true
	}

	fn create(&self, _rng: &Rng, config: &HashMap<String, String>) -> Result<BTreeMap<String, String>, ValueError> {
		let public_key =
			config.get("public_key").ok_or_else(|| ValueError::from(SolanaError::MissingPublicKey))?;

		let bytes = bs58_decode(public_key).into_vec().map_err(|e| {
			ValueError::from(SolanaError::InvalidPublicKey {
				reason: e.to_string(),
			})
		})?;

		if bytes.len() != 32 {
			return Err(ValueError::from(SolanaError::InvalidPublicKey {
				reason: format!("expected 32 bytes, got {}", bytes.len()),
			}));
		}

		Ok(BTreeMap::from([("public_key".into(), public_key.clone())]))
	}

	fn authenticate(
		&self,
		stored: &BTreeMap<String, String>,
		credentials: &HashMap<String, String>,
	) -> Result<AuthStep, ValueError> {
		let public_key_b58 =
			stored.get("public_key").ok_or_else(|| ValueError::from(SolanaError::MissingPublicKey))?;

		Ok(self.issue_signin_challenge(public_key_b58, credentials))
	}

	fn verify_challenge(
		&self,
		stored: &BTreeMap<String, String>,
		challenge: &HashMap<String, String>,
		credentials: &HashMap<String, String>,
	) -> Result<AuthStep, ValueError> {
		let public_key_b58 =
			stored.get("public_key").ok_or_else(|| ValueError::from(SolanaError::MissingPublicKey))?;
		let message = challenge
			.get("message")
			.ok_or_else(|| ValueError::from(SolanaError::MissingChallengeMessage))?;

		let Some(signature_b58) = credentials.get("signature") else {
			return Ok(AuthStep::Failed);
		};

		if let Some(echoed) = credentials.get("signed_message")
			&& echoed != message
		{
			return Ok(AuthStep::Rejected {
				reason: SIGNED_MESSAGE_MISMATCH.to_string(),
			});
		}

		self.verify_signature(public_key_b58, signature_b58, message)
	}
}

impl SolanaProvider {
	#[inline]
	fn verify_signature(
		&self,
		public_key_b58: &str,
		signature_b58: &str,
		message: &str,
	) -> Result<AuthStep, ValueError> {
		let pk_bytes: [u8; 32] = bs58_decode(public_key_b58)
			.into_vec()
			.map_err(|e| {
				ValueError::from(SolanaError::InvalidPublicKey {
					reason: e.to_string(),
				})
			})?
			.try_into()
			.map_err(|_| {
				ValueError::from(SolanaError::InvalidPublicKey {
					reason: "expected 32 bytes".to_string(),
				})
			})?;

		let verifying_key = VerifyingKey::from_bytes(&pk_bytes).map_err(|e| {
			ValueError::from(SolanaError::InvalidPublicKey {
				reason: e.to_string(),
			})
		})?;

		let sig_bytes: [u8; 64] = bs58_decode(signature_b58)
			.into_vec()
			.map_err(|e| {
				ValueError::from(SolanaError::InvalidSignature {
					reason: e.to_string(),
				})
			})?
			.try_into()
			.map_err(|_| {
				ValueError::from(SolanaError::InvalidSignature {
					reason: "expected 64 bytes".to_string(),
				})
			})?;

		let signature = Signature::from_bytes(&sig_bytes);

		match verifying_key.verify(message.as_bytes(), &signature) {
			Ok(()) => Ok(AuthStep::Authenticated),
			Err(_) => Ok(AuthStep::Failed),
		}
	}

	#[inline]
	fn issue_signin_challenge(&self, public_key_b58: &str, credentials: &HashMap<String, String>) -> AuthStep {
		let nonce_bytes = self.rng.bytes_32();
		let nonce: String = nonce_bytes.iter().map(|b| format!("{:02x}", b)).collect();

		reifydb_assertions! {
			assert!(
				nonce.len() == 64,
				"sign-in nonce must be 64 hex chars (32 bytes of entropy); a shorter nonce weakens \
				 challenge-replay resistance because an attacker can brute-force or precompute it \
				 (got {} chars)",
				nonce.len()
			);
		}

		let domain = credentials.get("domain").cloned().unwrap_or_else(|| "reifydb".to_string());
		let statement =
			credentials.get("statement").cloned().unwrap_or_else(|| "Sign in to ReifyDB".to_string());

		let issued_at = credentials.get("issued_at").cloned().unwrap_or_else(|| self.clock.now().to_string());

		let message = format!(
			"{domain} wants you to sign in with your Solana account:\n\
			 {address}\n\
			 \n\
			 {statement}\n\
			 \n\
			 Nonce: {nonce}\n\
			 Issued At: {issued_at}",
			domain = domain,
			address = public_key_b58,
			statement = statement,
			nonce = nonce,
			issued_at = issued_at,
		);

		AuthStep::Challenge {
			payload: HashMap::from([("message".into(), message), ("nonce".into(), nonce)]),
		}
	}
}

#[cfg(test)]
mod tests;
