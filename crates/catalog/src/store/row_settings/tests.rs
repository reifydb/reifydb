// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_encode_decode_row_settings() {
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(5).unwrap(),
		}),
		persistent: true,
	};
	let encoded = encode_row_settings(&settings);
	let decoded = decode_row_settings(&encoded).unwrap();
	assert_eq!(settings, decoded);
}

#[test]
fn test_encode_decode_row_settings_announced() {
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_hours(1).unwrap(),
		}),
		persistent: true,
	};
	let encoded = encode_row_settings(&settings);
	let decoded = decode_row_settings(&encoded).unwrap();
	assert_eq!(settings, decoded);
}

#[test]
fn test_encode_decode_row_settings_non_persistent() {
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(1).unwrap(),
		}),
		persistent: false,
	};
	let encoded = encode_row_settings(&settings);
	let decoded = decode_row_settings(&encoded).unwrap();
	assert_eq!(settings, decoded);
	assert!(!decoded.persistent);
}

#[test]
fn test_encode_decode_row_settings_no_ttl() {
	let settings = RowSettings {
		ttl: None,
		persistent: false,
	};
	let encoded = encode_row_settings(&settings);
	let decoded = decode_row_settings(&encoded).unwrap();
	assert_eq!(decoded.ttl, None);
	assert!(!decoded.persistent);
}
