// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::byte_size::ByteSize;

use super::*;
use crate::wal::nop_wal;

mod os_threads;

#[test]
fn test_new_version_provider() {
	let provider = StandardVersionProvider::new(CommitVersion(0), nop_wal(ByteSize::from_bytes(4096)).unwrap());
	assert_eq!(provider.current().unwrap(), 0);

	let recovered = StandardVersionProvider::new(CommitVersion(500), nop_wal(ByteSize::from_bytes(4096)).unwrap());
	assert_eq!(recovered.current().unwrap(), 500);
	assert_eq!(recovered.next().unwrap(), 501);
}

#[test]
fn test_next_version_sequential() {
	let provider = StandardVersionProvider::new(CommitVersion(0), nop_wal(ByteSize::from_bytes(4096)).unwrap());

	assert_eq!(provider.next().unwrap(), 1);
	assert_eq!(provider.current().unwrap(), 1);

	assert_eq!(provider.next().unwrap(), 2);
	assert_eq!(provider.current().unwrap(), 2);

	assert_eq!(provider.next().unwrap(), 3);
	assert_eq!(provider.current().unwrap(), 3);
}

#[test]
fn a_reserved_version_stays_invisible_until_published() {
	let provider = StandardVersionProvider::new(CommitVersion(0), nop_wal(ByteSize::from_bytes(4096)).unwrap());

	let reserved = provider.reserve().unwrap();
	assert_eq!(reserved, 1);
	assert_eq!(provider.current().unwrap(), 0, "reserve must not move the public version");

	let reserved_again = provider.reserve().unwrap();
	assert_eq!(reserved_again, 1, "an unpublished reservation must not consume the version");

	provider.publish(reserved);
	assert_eq!(provider.current().unwrap(), 1);
	assert_eq!(provider.next().unwrap(), 2);
}
