// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bs58::encode as bs58_encode;
use ed25519_dalek::{Signer, SigningKey};
use reifydb_runtime::context::clock::MockClock;

use super::*;

fn test_provider() -> SolanaProvider {
	let mock = MockClock::from_millis(1_700_000_000_000);
	SolanaProvider::new(Clock::Mock(mock), Rng::default())
}

fn seeded_provider(seed: u64) -> SolanaProvider {
	let mock = MockClock::from_millis(1_700_000_000_000);
	SolanaProvider::new(Clock::Mock(mock), Rng::seeded(seed))
}

fn issued_nonce(provider: &SolanaProvider) -> String {
	let (_, public_key_b58) = test_keypair();
	let stored = BTreeMap::from([("public_key".to_string(), public_key_b58)]);

	match provider.authenticate(&stored, &HashMap::new()).unwrap() {
		AuthStep::Challenge {
			payload,
		} => payload.get("nonce").expect("challenge must carry a nonce").clone(),
		other => panic!("expected Challenge, got {:?}", other),
	}
}

fn test_keypair() -> (SigningKey, String) {
	let secret: [u8; 32] = [
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
		29, 30, 31, 32,
	];
	let signing_key = SigningKey::from_bytes(&secret);
	let public_key = signing_key.verifying_key();
	let public_key_b58 = bs58_encode(public_key.as_bytes()).into_string();
	(signing_key, public_key_b58)
}

#[test]
fn test_create_stores_public_key() {
	let provider = test_provider();
	let (_, public_key_b58) = test_keypair();
	let config = HashMap::from([("public_key".to_string(), public_key_b58.clone())]);

	let stored = provider.create(&Rng::default(), &config).unwrap();
	assert_eq!(stored.get("public_key").unwrap(), &public_key_b58);
}

#[test]
fn test_create_requires_public_key() {
	let provider = test_provider();
	assert!(provider.create(&Rng::default(), &HashMap::new()).is_err());
}

#[test]
fn test_create_rejects_invalid_public_key() {
	let provider = test_provider();
	let config = HashMap::from([("public_key".to_string(), "not-valid-base58!!!".to_string())]);
	assert!(provider.create(&Rng::default(), &config).is_err());
}

#[test]
fn test_create_rejects_wrong_length_key() {
	let provider = test_provider();

	let short_key = bs58_encode(&[0u8; 16]).into_string();
	let config = HashMap::from([("public_key".to_string(), short_key)]);
	assert!(provider.create(&Rng::default(), &config).is_err());
}

#[test]
fn test_challenge_response_flow() {
	let provider = test_provider();
	let (signing_key, public_key_b58) = test_keypair();
	let stored = BTreeMap::from([("public_key".to_string(), public_key_b58)]);

	let step1 = provider.authenticate(&stored, &HashMap::new()).unwrap();
	let challenge_data = match step1 {
		AuthStep::Challenge {
			payload,
		} => payload,
		other => panic!("expected Challenge, got {:?}", other),
	};

	assert!(challenge_data.contains_key("message"));
	assert!(challenge_data.contains_key("nonce"));

	let message = challenge_data.get("message").unwrap();
	assert!(message.contains("wants you to sign in with your Solana account"));
	assert!(message.contains("Nonce:"));
	assert!(message.contains("Issued At: 2023-11-14T22:13:20.000000000Z"));

	let signature = signing_key.sign(message.as_bytes());
	let signature_b58 = bs58_encode(signature.to_bytes()).into_string();

	let credentials = HashMap::from([
		("signature".to_string(), signature_b58),
		("signed_message".to_string(), message.clone()),
	]);

	let step2 = provider.verify_challenge(&stored, &challenge_data, &credentials).unwrap();
	assert_eq!(step2, AuthStep::Authenticated);
}

#[test]
fn test_invalid_signature_fails() {
	let provider = test_provider();
	let (_, public_key_b58) = test_keypair();
	let stored = BTreeMap::from([("public_key".to_string(), public_key_b58)]);

	let wrong_key = SigningKey::from_bytes(&[99u8; 32]);
	let signature = wrong_key.sign(b"some message");
	let signature_b58 = bs58_encode(signature.to_bytes()).into_string();

	let challenge = HashMap::from([("message".to_string(), "some message".to_string())]);
	let credentials = HashMap::from([
		("signature".to_string(), signature_b58),
		("signed_message".to_string(), "some message".to_string()),
	]);

	let step = provider.verify_challenge(&stored, &challenge, &credentials).unwrap();
	assert_eq!(step, AuthStep::Failed);
}

#[test]
fn test_nonce_is_reproducible_from_the_injected_seed() {
	let first = issued_nonce(&seeded_provider(42));
	let second = issued_nonce(&seeded_provider(42));

	assert_eq!(first, second, "same seed must yield the same nonce; the provider is bypassing its Rng");
}

#[test]
fn test_nonce_differs_across_seeds() {
	let first = issued_nonce(&seeded_provider(42));
	let second = issued_nonce(&seeded_provider(43));

	assert_ne!(first, second, "distinct seeds must yield distinct nonces; entropy collapsed to a constant");
}

#[test]
fn test_nonce_keeps_full_entropy_under_a_seed() {
	let nonce = issued_nonce(&seeded_provider(42));

	assert_eq!(nonce.len(), 64, "nonce must stay 32 bytes of entropy rendered as 64 hex chars");
	assert!(nonce.chars().all(|c| c.is_ascii_hexdigit()), "nonce must be hex; got {nonce}");
}
