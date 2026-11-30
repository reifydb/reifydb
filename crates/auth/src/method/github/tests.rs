// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_create_stores_user_id_and_login() {
	let config = HashMap::from([
		("user_id".to_string(), "583231".to_string()),
		("login".to_string(), "octocat".to_string()),
	]);

	let stored = GithubProvider::new(None).create(&Rng::default(), &config).unwrap();
	assert_eq!(stored.get("user_id").unwrap(), "583231");
	assert_eq!(stored.get("login").unwrap(), "octocat");
}

#[test]
fn test_create_requires_user_id() {
	assert!(GithubProvider::new(None).create(&Rng::default(), &HashMap::new()).is_err());
}

#[test]
fn test_create_rejects_non_numeric_user_id() {
	let config = HashMap::from([("user_id".to_string(), "octocat".to_string())]);
	assert!(GithubProvider::new(None).create(&Rng::default(), &config).is_err());
}

#[test]
fn test_create_rejects_empty_user_id() {
	let config = HashMap::from([("user_id".to_string(), "".to_string())]);
	assert!(GithubProvider::new(None).create(&Rng::default(), &config).is_err());
}

#[test]
fn test_authenticate_matching_user_id() {
	let stored = BTreeMap::from([("user_id".to_string(), "583231".to_string())]);
	let credentials = HashMap::from([("github_user_id".to_string(), "583231".to_string())]);

	let step = GithubProvider::new(None).authenticate(&stored, &credentials).unwrap();
	assert_eq!(step, AuthStep::Authenticated);
}

#[test]
fn test_authenticate_mismatched_user_id_fails() {
	let stored = BTreeMap::from([("user_id".to_string(), "583231".to_string())]);
	let credentials = HashMap::from([("github_user_id".to_string(), "999999".to_string())]);

	let step = GithubProvider::new(None).authenticate(&stored, &credentials).unwrap();
	assert_eq!(step, AuthStep::Failed);
}

#[test]
fn test_authenticate_without_verified_user_id_fails() {
	let stored = BTreeMap::from([("user_id".to_string(), "583231".to_string())]);
	let credentials = HashMap::from([
		("code".to_string(), "some-oauth-code".to_string()),
		("state".to_string(), "some-state".to_string()),
	]);

	let step = GithubProvider::new(None).authenticate(&stored, &credentials).unwrap();
	assert_eq!(step, AuthStep::Failed);
}
