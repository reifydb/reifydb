// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::SystemSequenceKey;
use crate::interface::catalog::id::index::SequenceId;

#[test]
fn system_sequence_key_encode_decode() {
	let key = SystemSequenceKey {
		sequence: SequenceId(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xFA, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = SystemSequenceKey::decode(&encoded).unwrap();
	assert_eq!(key.sequence.0, 0xABCD);
}

use super::{SystemVersion, SystemVersionKey};

#[test]
fn test_encode_decode_storage_version() {
	let key = SystemVersionKey {
		version: SystemVersion::Storage,
	};
	let encoded = key.encode();
	let expected = vec![0xF5, 0xFE];
	assert_eq!(encoded.as_slice(), expected);

	let key = SystemVersionKey::decode(&encoded).unwrap();
	assert_eq!(key.version, SystemVersion::Storage);
}

use std::ops::Bound;

use super::{EpochSeconds, VersionEpochKey};

fn sec(seconds: u64) -> EpochSeconds {
	EpochSeconds::new(seconds)
}

#[test]
fn version_epoch_key_encode_decode() {
	let key = VersionEpochKey {
		bucket: sec(0x0123456789ABCDEF),
	};
	let encoded = key.encode();
	let decoded = VersionEpochKey::decode(&encoded).unwrap();
	assert_eq!(decoded.bucket, sec(0x0123456789ABCDEF));
}

#[test]
fn test_descending_order_so_newer_bucket_sorts_first() {
	let older = VersionEpochKey::encoded(sec(100));
	let newer = VersionEpochKey::encoded(sec(200));
	assert!(
		newer < older,
		"a newer (larger) bucket must encode to smaller key bytes so at_or_before can take the first entry at-or-after the target"
	);
}

#[test]
fn test_at_or_before_lower_bound_is_target_bucket() {
	let target = sec(150);
	let range = VersionEpochKey::at_or_before(target).encode();
	assert_eq!(range.start, Bound::Included(VersionEpochKey::encoded(target)));
	assert_eq!(range.end, Bound::Included(VersionEpochKey::encoded(sec(0))));

	assert!(VersionEpochKey::encoded(target) >= VersionEpochKey::encoded(target));
	assert!(VersionEpochKey::encoded(sec(151)) < VersionEpochKey::encoded(target));
}

use super::MigrationKey;
use crate::interface::catalog::id::routine::MigrationId;

#[test]
fn migration_key_encode_decode() {
	let key = MigrationKey {
		migration: MigrationId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = MigrationKey::decode(&encoded).unwrap();
	assert_eq!(decoded.migration, MigrationId(0xABCD));
}

use super::MigrationEventKey;
use crate::interface::catalog::id::routine::MigrationEventId;

#[test]
fn migration_event_key_encode_decode() {
	let key = MigrationEventKey {
		event: MigrationEventId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = MigrationEventKey::decode(&encoded).unwrap();
	assert_eq!(decoded.event, MigrationEventId(0xABCD));
}
