// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, Barrier},
	thread,
};

use reifydb::{auth::service::AuthResponse, testing::db::TestDb, value::value::Value};
use reifydb_test_harness::{
	auth::{AuthResponseAssert, auth_service},
	fixture::identity::identity,
	lookup::{find_identity_by_attribute, find_identity_by_name},
};

use crate::auth::solana::{begin_challenge, complete_challenge, keypair, provision_credentials, sign};

#[test]
fn test_failed_verification_creates_no_identity() {
	// No identity may exist until a signature verifies, otherwise anyone can squat any wallet.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (_, pubkey) = keypair(41);
	let (attacker_key, _) = keypair(42);

	let service = auth_service(&db).build();
	let (challenge_id, message) = begin_challenge(&service, provision_credentials(&pubkey));

	let response = complete_challenge(&service, &attacker_key, challenge_id, &message);

	assert!(
		matches!(response, AuthResponse::Failed { .. }),
		"a signature from a key other than the claimed wallet must not authenticate, got {:?}",
		response
	);
	assert!(
		find_identity_by_name(&db, &pubkey).is_none(),
		"a wallet whose signature never verified must leave no identity behind"
	);
	assert!(
		find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey)).is_none(),
		"a wallet whose signature never verified must leave no lookup attribute behind"
	);
}

#[test]
fn test_abandoned_challenge_creates_no_identity() {
	// Issuing a challenge is unauthenticated, so it must cost the database nothing at all.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (_, pubkey) = keypair(43);

	let service = auth_service(&db).build();
	let (_challenge_id, _message) = begin_challenge(&service, provision_credentials(&pubkey));

	assert!(
		find_identity_by_name(&db, &pubkey).is_none(),
		"issuing a challenge must write no identity, the signature has not been seen yet"
	);
	assert!(
		find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey)).is_none(),
		"issuing a challenge must write no lookup attribute, the signature has not been seen yet"
	);
}

#[test]
fn test_successful_provision_creates_identity_once() {
	// A repeat login must reuse the provisioned identity, never split a wallet across two.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (signing_key, pubkey) = keypair(44);

	let service = auth_service(&db).build();
	let (challenge_id, message) = begin_challenge(&service, provision_credentials(&pubkey));
	let (identity, _token) =
		complete_challenge(&service, &signing_key, challenge_id, &message).expect_authenticated();

	assert_eq!(
		find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey.clone())).map(|i| i.id),
		Some(identity),
		"a verified signature must provision the identity together with its lookup attribute"
	);

	let (second_id, second_message) = begin_challenge(&service, provision_credentials(&pubkey));
	let (second_identity, _second_token) =
		complete_challenge(&service, &signing_key, second_id, &second_message).expect_authenticated();

	assert_eq!(
		second_identity, identity,
		"a repeat wallet login must resolve the provisioned identity, never provision a second one"
	);
}

#[test]
fn test_auto_provision_writes_public_key_attribute() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (signing_key, pubkey) = keypair(9);

	let service = auth_service(&db).build();
	let (challenge_id, message) = begin_challenge(
		&service,
		HashMap::from([("identifier".to_string(), pubkey.clone()), ("public_key".to_string(), pubkey.clone())]),
	);

	let (identity, _token) =
		complete_challenge(&service, &signing_key, challenge_id, &message).expect_authenticated();

	// Auto-provisioning must record the lookup attribute or a renamed identity is unreachable.
	let found = find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey));
	assert_eq!(found.map(|ident| ident.id), Some(identity));
}

#[test]
fn test_provision_rejects_identifier_that_is_not_the_public_key() {
	// A free-form identifier lets an unauthenticated caller squat any name against any wallet.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (_, pubkey) = keypair(51);
	let chosen_name = "vitalik";

	let service = auth_service(&db).build();
	let response = service
		.authenticate(
			"solana",
			HashMap::from([
				("identifier".to_string(), chosen_name.to_string()),
				("public_key".to_string(), pubkey.clone()),
			]),
		)
		.unwrap();

	assert!(
		matches!(response, AuthResponse::Failed { .. }),
		"an identifier that is not the wallet address must be refused before any challenge is issued, got {:?}",
		response
	);
	assert!(
		find_identity_by_name(&db, chosen_name).is_none(),
		"a refused provision must not create the identity it was asked to squat"
	);
	assert!(
		find_identity_by_name(&db, &pubkey).is_none(),
		"a refused provision must not create the wallet-named identity either"
	);
	assert!(
		find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey)).is_none(),
		"a refused provision must leave no lookup attribute bound to the wallet"
	);
}

#[test]
fn test_provision_cannot_bind_a_registered_wallet_to_a_second_name() {
	// A duplicate wallet attribute makes resolution pick whichever row the scan reaches first.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let (_, pubkey) = keypair(52);
	let owner = identity(&pubkey).solana_key(&pubkey).create(&db);

	let service = auth_service(&db).build();
	let response = service
		.authenticate(
			"solana",
			HashMap::from([
				("identifier".to_string(), "squatter".to_string()),
				("public_key".to_string(), pubkey.clone()),
			]),
		)
		.unwrap();

	assert!(
		matches!(response, AuthResponse::Failed { .. }),
		"a wallet that already has an identity must not be provisioned under a second name, got {:?}",
		response
	);
	assert!(
		find_identity_by_name(&db, "squatter").is_none(),
		"the wallet already resolves to its owner, so no second identity may be created for it"
	);
	assert_eq!(
		find_identity_by_attribute(&db, "solana_public_key", &Value::Utf8(pubkey)).map(|ident| ident.id),
		Some(owner.id),
		"the wallet attribute must still resolve to the identity that proved ownership of it"
	);
}

#[test]
fn test_concurrent_sign_ins_all_authenticate() {
	// Concurrent sign-ins must never fail on a transaction conflict.
	let db = TestDb::builder().running_clock().memory(|builder| builder);
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let service = auth_service(&db).build();
	let threads = 16;
	let barrier = Arc::new(Barrier::new(threads));

	let handles: Vec<_> = (0..threads)
		.map(|i| {
			let service = service.clone();
			let barrier = barrier.clone();
			thread::spawn(move || {
				let (signing_key, pubkey) = keypair(100 + i as u8);
				let (challenge_id, message) = begin_challenge(&service, provision_credentials(&pubkey));
				barrier.wait();
				service.authenticate(
					"solana",
					HashMap::from([
						("challenge_id".to_string(), challenge_id),
						("signature".to_string(), sign(&signing_key, &message)),
						("signed_message".to_string(), message),
					]),
				)
			})
		})
		.collect();

	let failures: Vec<String> = handles
		.into_iter()
		.map(|handle| handle.join().unwrap())
		.filter_map(|result| match result {
			Ok(AuthResponse::Authenticated {
				..
			}) => None,
			other => Some(format!("{other:?}")),
		})
		.collect();

	assert!(
		failures.is_empty(),
		"every concurrent sign-in must authenticate, {} of {} failed: {:?}",
		failures.len(),
		threads,
		failures
	);
}
