// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::{EntryKind, classify_key};

#[test]
fn test_classify_key_unknown() {
	let key = EncodedKey::new(vec![0u8; 10]);
	assert!(matches!(classify_key(&key), EntryKind::Multi));
}
