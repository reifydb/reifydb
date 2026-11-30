// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::value::{datetime::DateTime, duration::Duration};

use super::Coord;
use crate::window::coord::ByDateTime;

#[test]
fn floor_to_rounds_a_pre_epoch_instant_down_not_toward_zero() {
	let span = Duration::from_seconds(1).unwrap();
	assert_eq!(
		ByDateTime(DateTime::from_nanos(-1)).floor_to(span),
		ByDateTime(DateTime::from_nanos(-1_000_000_000))
	);
}

#[test]
fn datetime_extend_key_matches_the_datetime_key_encoding() {
	let dt = DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 25).unwrap();

	let bare = ByDateTime(dt).extend_key(EncodedKey::builder()).build();
	assert_eq!(bare, EncodedKey::builder().datetime(&dt).build());

	let prefixed = ByDateTime(dt).extend_key(EncodedKey::builder().u32(7u32)).build();
	assert_eq!(prefixed, EncodedKey::builder().u32(7u32).datetime(&dt).build());
	assert_eq!(prefixed.len(), bare.len() + 4, "the prefix must not be re-encoded or dropped");
}
