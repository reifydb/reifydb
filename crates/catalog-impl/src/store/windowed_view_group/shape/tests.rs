// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::ViewId;

use super::{deserialize_members, serialize_members};

#[test]
fn test_members_round_trip_in_declaration_order() {
	let original = vec![ViewId(30), ViewId(10), ViewId(20)];
	assert_eq!(deserialize_members(&serialize_members(&original)), original);
}

#[test]
fn test_empty_members_round_trip() {
	assert!(deserialize_members(&serialize_members(&[])).is_empty());
}
