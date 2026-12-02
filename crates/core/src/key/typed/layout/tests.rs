// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};

use super::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues};
use crate::{
	key::{
		operator::state::group::GroupId,
		typed::{
			BoundedKey, DenseKey, KeyLayout,
			direction::{Asc, Desc, Direction, KeyField},
		},
	},
	metrics::heap::HeapSize,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
struct ProbeKey {
	threshold: Desc<u64>,
	side: Asc<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
struct JoinLeftKey {
	group: Desc<GroupId>,
	row: Asc<RowNumber>,
}

fn probe(threshold: u64, side: u8) -> ProbeKey {
	ProbeKey {
		threshold: Desc(threshold),
		side: Asc(side),
	}
}

#[test]
fn columns_follow_the_field_order() {
	assert_eq!(ProbeKey::COLUMNS.len(), 2);
	assert_eq!(ProbeKey::COLUMNS[0].name, "threshold");
	assert_eq!(ProbeKey::COLUMNS[1].name, "side");
}

#[test]
fn columns_carry_the_declared_direction_and_type() {
	assert_eq!(
		ProbeKey::COLUMNS[0],
		KeyColumn {
			name: "threshold",
			ty: KeyColumnType::U64,
			direction: Direction::Desc,
		}
	);
	assert_eq!(
		ProbeKey::COLUMNS[1],
		KeyColumn {
			name: "side",
			ty: KeyColumnType::U8,
			direction: Direction::Asc,
		}
	);
}

#[test]
fn derived_ord_agrees_with_every_column_direction() {
	for (index, column) in ProbeKey::COLUMNS.iter().enumerate() {
		let (low, high) = match index {
			0 => (probe(1, 0), probe(2, 0)),
			_ => (probe(1, 0), probe(1, 1)),
		};
		match column.direction {
			Direction::Asc => assert!(low < high, "column {} must sort ascending", column.name),
			Direction::Desc => assert!(low > high, "column {} must sort descending", column.name),
		}
	}
}

#[test]
fn leading_column_outranks_the_trailing_one() {
	assert!(probe(2, 255) < probe(1, 0));
}

#[test]
fn heap_size_of_a_fixed_width_key_is_zero() {
	assert_eq!(probe(1, 0).heap_size(), 0);
}

#[test]
fn low_is_the_first_key_in_the_declared_order() {
	assert_eq!(ProbeKey::low(), probe(u64::MAX, u8::MIN));
}

#[test]
fn successor_advances_the_rightmost_column_first() {
	assert_eq!(probe(9, 3).successor(), Some(probe(9, 4)));
}

#[test]
fn successor_carries_left_and_resets_the_columns_to_its_right() {
	assert_eq!(probe(9, u8::MAX).successor(), Some(probe(8, u8::MIN)));
}

#[test]
fn successor_is_none_only_when_every_column_overflows() {
	assert_eq!(probe(0, u8::MAX).successor(), None);
	assert!(probe(0, 254).successor().is_some());
	assert!(probe(1, u8::MAX).successor().is_some());
}

#[test]
fn successor_never_skips_a_key_in_the_derived_order() {
	let mut walked = probe(u64::MAX, u8::MAX - 2);
	for _ in 0..4 {
		let next = walked.successor().unwrap();
		assert!(next > walked);
		walked = next;
	}
	assert_eq!(walked, probe(u64::MAX - 1, 1));
}

#[test]
fn the_catalogue_join_key_shape_compiles_and_orders_both_ways() {
	assert_eq!(
		JoinLeftKey::COLUMNS,
		&[
			KeyColumn {
				name: "group",
				ty: KeyColumnType::Blob24,
				direction: Direction::Desc,
			},
			KeyColumn {
				name: "row",
				ty: KeyColumnType::U64,
				direction: Direction::Asc,
			},
		]
	);
	assert_eq!(
		JoinLeftKey::low(),
		JoinLeftKey {
			group: Desc(GroupId::MAX),
			row: Asc(RowNumber(0)),
		}
	);
	let key = JoinLeftKey {
		group: Desc(GroupId::hashed(Hash128(7))),
		row: Asc(RowNumber(u64::MAX)),
	};
	assert_eq!(
		key.successor(),
		Some(JoinLeftKey {
			group: Desc(GroupId::hashed(Hash128(6))),
			row: Asc(RowNumber(0)),
		})
	);
}
#[test]
fn key_values_round_trip_through_the_column_values() {
	let key = probe(0x0123_4567_89ab_cdef, 7);
	let values = key.key_values();
	assert_eq!(ProbeKey::from_key_values(&values), Some(key));

	let join = JoinLeftKey {
		group: Desc(GroupId::hashed(Hash128(u128::MAX - 3))),
		row: Asc(RowNumber(42)),
	};
	assert_eq!(JoinLeftKey::from_key_values(&join.key_values()), Some(join));
}

#[test]
fn key_values_are_ordinal_and_typed_like_the_columns() {
	let key = probe(9, 3);
	let values = key.key_values();
	assert_eq!(values.len(), ProbeKey::COLUMNS.len());
	for (value, column) in values.iter().zip(ProbeKey::COLUMNS) {
		assert_eq!(value.column_type(), column.ty, "column {} binds the wrong width", column.name);
	}
	assert_eq!(values[0], KeyValue::U64(9));
	assert_eq!(values[1], KeyValue::U8(3));
}

#[test]
fn a_descending_column_keeps_its_own_value_not_its_complement() {
	let key = probe(5, 0);
	assert_eq!(key.key_values()[0], KeyValue::U64(5));
}

#[test]
fn a_value_list_of_the_wrong_length_is_refused() {
	assert_eq!(ProbeKey::from_key_values(&[KeyValue::U64(1)]), None);
	assert_eq!(ProbeKey::from_key_values(&[KeyValue::U64(1), KeyValue::U8(2), KeyValue::U8(3)]), None);
}

#[test]
fn a_value_of_the_wrong_width_is_refused() {
	assert_eq!(ProbeKey::from_key_values(&[KeyValue::Blob16([0; 16]), KeyValue::U8(2)]), None);
}
