// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{Arc, Barrier},
	thread,
};

use super::*;
use crate::auth::solana::sign;

#[test]
fn test_concurrent_sign_ins_all_authenticate() {
	// Concurrent sign-ins must never fail on a transaction conflict.
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE AUTHENTICATION METHOD solana WITH { ttl: forever }");
	let service = db.auth_service_factory().build();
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
