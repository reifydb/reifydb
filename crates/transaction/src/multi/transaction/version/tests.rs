// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use super::*;

#[test]
fn test_new_version_provider() {
	let provider = StandardVersionProvider::new(CommitVersion(0));
	assert_eq!(provider.current().unwrap(), 0);

	let recovered = StandardVersionProvider::new(CommitVersion(500));
	assert_eq!(recovered.current().unwrap(), 500);
	assert_eq!(recovered.next().unwrap(), 501);
}

#[test]
fn test_next_version_sequential() {
	let provider = StandardVersionProvider::new(CommitVersion(0));

	assert_eq!(provider.next().unwrap(), 1);
	assert_eq!(provider.current().unwrap(), 1);

	assert_eq!(provider.next().unwrap(), 2);
	assert_eq!(provider.current().unwrap(), 2);

	assert_eq!(provider.next().unwrap(), 3);
	assert_eq!(provider.current().unwrap(), 3);
}

#[test]
fn test_concurrent_version_allocation() {
	let provider = Arc::new(StandardVersionProvider::new(CommitVersion(0)));

	let mut handles = vec![];

	for _ in 0..10 {
		let provider_clone = Arc::clone(&provider);
		let handle = thread::spawn(move || {
			let mut versions = vec![];
			for _ in 0..100 {
				versions.push(provider_clone.next().unwrap());
			}
			versions
		});
		handles.push(handle);
	}

	let mut all_versions = vec![];
	for handle in handles {
		let mut versions = handle.join().unwrap();
		all_versions.append(&mut versions);
	}

	all_versions.sort();

	for i in 1..all_versions.len() {
		assert_ne!(all_versions[i - 1], all_versions[i], "Duplicate version found: {}", all_versions[i]);
	}

	assert_eq!(all_versions.len(), 1000);

	assert_eq!(all_versions[0], 1);
	assert_eq!(all_versions[999], 1000);
}

#[test]
fn a_reserved_version_stays_invisible_until_published() {
	let provider = StandardVersionProvider::new(CommitVersion(0));

	let reserved = provider.reserve().unwrap();
	assert_eq!(reserved, 1);
	assert_eq!(provider.current().unwrap(), 0, "reserve must not move the public version");

	let reserved_again = provider.reserve().unwrap();
	assert_eq!(reserved_again, 1, "an unpublished reservation must not consume the version");

	provider.publish(reserved);
	assert_eq!(provider.current().unwrap(), 1);
	assert_eq!(provider.next().unwrap(), 2);
}
