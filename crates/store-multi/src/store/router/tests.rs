// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_classify_key_unknown() {
	let key = EncodedKey::new(vec![0u8; 10]);
	assert!(matches!(classify_key(&key), EntryKind::Multi));
}
