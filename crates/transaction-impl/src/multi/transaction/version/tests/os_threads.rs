// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use super::*;

#[test]
fn test_concurrent_version_allocation() {
	let provider =
		Arc::new(StandardVersionProvider::new(CommitVersion(0), nop_wal(ByteSize::from_bytes(4096)).unwrap()));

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
