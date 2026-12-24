// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;

use super::StateBatch;
use crate::{
	actors::pending::PendingWrite,
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	},
};

fn key(byte: u8) -> GroupStateKey {
	let width = suffix_width_of(KeyspaceId::CUSTOM_UNMANAGED).expect("the fixture keyspace is catalogued");
	OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, vec![byte; width])
}

fn set(byte: u8) -> Option<PendingWrite> {
	Some(PendingWrite::Set(EncodedPodRow::new(&[byte]).into_bytes()))
}

#[test]
fn a_rebuilt_batch_refuses_parts_of_unequal_length() {
	let rebuilt = StateBatch::from_parts(vec![key(1), key(2)], vec![None, None], vec![set(1), set(2)])
		.expect("parts of equal length rebuild");
	assert_eq!(rebuilt.len(), 2, "precondition: equal parts rebuild every slot");

	let short_values = StateBatch::from_parts(vec![key(1), key(2)], vec![None], vec![set(1), set(2)]);
	let short_ops = StateBatch::from_parts(vec![key(1), key(2)], vec![None, None], vec![set(1)]);
	let long_values =
		StateBatch::from_parts(vec![key(1)], vec![None, Some(EncodedPodRow::new(&[1]))], vec![set(1)]);

	for (name, result) in [("short values", short_values), ("short ops", short_ops), ("long values", long_values)] {
		let err = result.err().unwrap_or_else(|| panic!("{name} must be refused"));
		assert_eq!(err.0.code, "INTERNAL_ERROR", "{name} must be refused as an internal error");
	}
}
