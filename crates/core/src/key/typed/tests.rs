// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

use super::{BoundedKey, DenseKey, Edge, OpaqueKey};

#[test]
fn unit_key_has_no_successor() {
	assert_eq!(<() as BoundedKey>::low(), ());
	assert_eq!(<() as DenseKey>::successor(&()), None);
}

#[test]
fn encoded_key_low_is_empty() {
	assert_eq!(<OpaqueKey as BoundedKey>::low().as_slice(), &[] as &[u8]);
}

#[test]
fn encoded_key_successor_appends_a_zero_byte() {
	let key = EncodedKey::new([0x01, 0x02]);
	assert_eq!(key.successor().unwrap().as_slice(), &[0x01, 0x02, 0x00]);
}

#[test]
fn encoded_key_successor_never_runs_out() {
	let all_ones = EncodedKey::new([0xff, 0xff, 0xff]);
	assert!(all_ones.successor().is_some());
	assert!(EncodedKey::new([]).successor().is_some());
}

#[test]
fn encoded_key_successor_is_the_immediate_next_key() {
	let key = EncodedKey::new([0x01]);
	let successor = key.successor().unwrap();
	assert!(successor > key);
	assert!(EncodedKey::new([0x01, 0x00, 0x00]) > successor);
	assert!(EncodedKey::new([0x02]) > successor);
}

#[test]
fn exclusive_upper_end_carries_a_key_or_the_top() {
	let end: Edge<OpaqueKey> = Edge::Key(EncodedKey::new([0x01]));
	assert_ne!(end, Edge::Top);
	assert_eq!(end.clone(), end);
}

#[test]
fn just_past_names_a_key_that_needs_no_successor() {
	assert_eq!(Edge::just_past(&()), Edge::AfterKey(()));
	assert!(Edge::just_past(&()).covers(&()));
}

#[test]
fn just_past_covers_its_own_key_and_nothing_after_it() {
	let key = EncodedKey::new([0x01, 0x02]);
	let end = Edge::just_past(&key);
	assert!(end.covers(&key));
	assert!(!end.covers(&key.successor().unwrap()));
	assert!(!end.covers(&EncodedKey::new([0x02])));
	assert_eq!(end, Edge::Key(EncodedKey::new([0x01, 0x02, 0x00])));
}
