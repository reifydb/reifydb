// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_password_create_and_authenticate() {
	let provider = PasswordProvider;
	let config = HashMap::from([("password".to_string(), "secret123".to_string())]);

	let stored = provider.create(&Rng::default(), &config).unwrap();
	assert!(stored.contains_key("phc"));
	assert!(stored.get("phc").unwrap().starts_with("$argon2id$"));
	assert_eq!(stored.get("algorithm_version").unwrap(), "1");

	let correct = HashMap::from([("password".to_string(), "secret123".to_string())]);
	assert_eq!(provider.authenticate(&stored, &correct).unwrap(), AuthStep::Authenticated);

	let wrong = HashMap::from([("password".to_string(), "wrong_password".to_string())]);
	assert_eq!(provider.authenticate(&stored, &wrong).unwrap(), AuthStep::Failed);
}

#[test]
fn test_create_rejects_empty_password() {
	let provider = PasswordProvider;
	let config = HashMap::from([("password".to_string(), String::new())]);
	let err = provider.create(&Rng::default(), &config).unwrap_err();
	assert_eq!(err.diagnostic().code, "AU_001");
}

#[test]
fn test_authenticate_rejects_empty_password() {
	let provider = PasswordProvider;
	let stored = BTreeMap::from([
		("phc".into(), argon2_instance().hash_password(b"").unwrap().to_string()),
		("algorithm_version".into(), "1".into()),
	]);
	let creds = HashMap::from([("password".to_string(), String::new())]);
	let err = provider.authenticate(&stored, &creds).unwrap_err();
	assert_eq!(err.diagnostic().code, "AU_001");
}

#[test]
fn test_password_requires_password_field() {
	let provider = PasswordProvider;
	let config = HashMap::new();
	assert!(provider.create(&Rng::default(), &config).is_err());
}

#[test]
fn test_authenticate_corrupted_hash() {
	let provider = PasswordProvider;
	let stored = BTreeMap::from([
		("phc".into(), "not-a-valid-phc-string".to_string()),
		("algorithm_version".into(), "1".into()),
	]);
	let creds = HashMap::from([("password".to_string(), "anything".to_string())]);
	assert!(provider.authenticate(&stored, &creds).is_err());
}

#[test]
fn test_authenticate_missing_phc() {
	let provider = PasswordProvider;
	let stored = BTreeMap::new();
	let creds = HashMap::from([("password".to_string(), "anything".to_string())]);
	assert!(provider.authenticate(&stored, &creds).is_err());
}

#[test]
fn test_authenticate_missing_password_credential() {
	let provider = PasswordProvider;
	let config = HashMap::from([("password".to_string(), "secret123".to_string())]);
	let stored = provider.create(&Rng::default(), &config).unwrap();
	let empty_creds = HashMap::new();
	assert!(provider.authenticate(&stored, &empty_creds).is_err());
}
