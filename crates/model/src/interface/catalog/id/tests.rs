// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use postcard::{from_bytes, to_stdvec};

use crate::interface::catalog::id::{
	buffer::{RingBufferId, SeriesId},
	column::ColumnId,
	durability::Durability,
	object::TableId,
};

const USER_ID_START: u64 = 16385;

fn reserved_series_ids() -> [SeriesId; 7] {
	[
		SeriesId::RUNTIME_MEMORY_SNAPSHOTS,
		SeriesId::RUNTIME_MVCC_SNAPSHOTS,
		SeriesId::RUNTIME_OPERATORS_SNAPSHOTS,
		SeriesId::INSTRUMENTS_SNAPSHOTS,
		SeriesId::PROFILER_SPANS_SNAPSHOTS,
		SeriesId::EPOCH_SNAPSHOTS,
		SeriesId::LIFECYCLE_SNAPSHOTS,
	]
}

fn reserved_column_arrays() -> [&'static [ColumnId]; 7] {
	[
		&ColumnId::RUNTIME_MEMORY_SNAPSHOTS_COLUMNS,
		&ColumnId::RUNTIME_MVCC_SNAPSHOTS_COLUMNS,
		&ColumnId::RUNTIME_OPERATORS_SNAPSHOTS_COLUMNS,
		&ColumnId::INSTRUMENTS_SNAPSHOTS_COLUMNS,
		&ColumnId::PROFILER_SPANS_SNAPSHOTS_COLUMNS,
		&ColumnId::EPOCH_SNAPSHOTS_COLUMNS,
		&ColumnId::LIFECYCLE_SNAPSHOTS_COLUMNS,
	]
}

#[test]
fn system_series_ids_are_reserved_unique_and_below_user_range() {
	let mut seen = HashSet::new();
	assert!(seen.insert(RingBufferId::REQUEST_HISTORY.number()), "ringbuffer source id setup");
	assert!(seen.insert(RingBufferId::STATEMENT_STATS.number()), "ringbuffer source id setup");

	for id in reserved_series_ids() {
		assert!(id.number() < USER_ID_START, "system series id {} leaks into the user range", id.number());
		assert!(
			seen.insert(id.number()),
			"system series id {} collides with another reserved source id",
			id.number()
		);
	}
}

#[test]
fn system_column_ids_are_reserved_unique_and_below_user_range() {
	let mut seen = HashSet::new();
	for ringbuffer_column in 1..=18u64 {
		assert!(seen.insert(ringbuffer_column), "ringbuffer column id setup");
	}

	let mut count = 0;
	for array in reserved_column_arrays() {
		for &id in array {
			assert!(id.0 < USER_ID_START, "system column id {} leaks into the user range", id.0);
			assert!(
				seen.insert(id.0),
				"system column id {} collides with another reserved column id",
				id.0
			);
			count += 1;
		}
	}

	assert_eq!(count, 4 * 6 + 16 + 7 + 11, "expected exactly 58 reserved system column ids");
}

#[test]
fn snapshot_column_arrays_have_expected_widths() {
	let arrays = reserved_column_arrays();
	for array in &arrays[..4] {
		assert_eq!(array.len(), 6, "long-format snapshot series must declare 6 column ids");
	}
	assert_eq!(arrays[4].len(), 16, "spans snapshot series must declare 16 column ids");
	assert_eq!(arrays[5].len(), 7, "epoch snapshot series must declare 7 column ids");
	assert_eq!(arrays[6].len(), 11, "lifecycle snapshot series must declare 11 column ids");
}

use crate::interface::catalog::id::{object::NamespaceId, routine::ProcedureId};

#[test]
fn same_namespace_and_name_yield_the_same_id() {
	let a = ProcedureId::ephemeral_of(NamespaceId(7), "refund");
	let b = ProcedureId::ephemeral_of(NamespaceId(7), "refund");
	assert_eq!(a, b, "a binding stored against this id must resolve after a restart");
}

#[test]
fn every_derived_id_lands_in_the_reserved_range() {
	for name in ["", "a", "refund", "\u{1f600}", &"x".repeat(4096)] {
		for ns in [0u64, 1, u64::MAX] {
			let id = ProcedureId::ephemeral_of(NamespaceId(ns), name);
			assert!(
				id.is_ephemeral(),
				"derived id for `{}` in namespace {} escaped the reserved range",
				name,
				ns
			);
		}
	}
}

#[test]
fn the_same_name_in_two_namespaces_yields_two_ids() {
	let a = ProcedureId::ephemeral_of(NamespaceId(7), "refund");
	let b = ProcedureId::ephemeral_of(NamespaceId(8), "refund");
	assert_ne!(a, b);
}

#[test]
fn two_names_in_one_namespace_yield_two_ids() {
	let a = ProcedureId::ephemeral_of(NamespaceId(7), "refund");
	let b = ProcedureId::ephemeral_of(NamespaceId(7), "audit");
	assert_ne!(a, b);
}

#[test]
fn the_namespace_and_name_boundary_is_unambiguous() {
	let a = ProcedureId::ephemeral_of(NamespaceId(0), "\u{1}refund");
	let b = ProcedureId::ephemeral_of(
		NamespaceId(u64::from_le_bytes(*b"\x00\x00\x00\x00\x00\x00\x00\x01")),
		"refund",
	);
	assert_ne!(a, b);
}

#[test]
fn a_volatile_id_reports_volatile_and_a_persistent_id_reports_persistent() {
	// Without the id carrying its durability the store cannot tell a memory-only object from a durable one.
	assert_eq!(TableId::volatile(7).durability(), Durability::Volatile);
	assert_eq!(TableId::persistent(7).durability(), Durability::Persistent);
	assert_eq!(SeriesId::volatile(7).durability(), Durability::Volatile);
	assert_eq!(SeriesId::persistent(7).durability(), Durability::Persistent);
	assert_eq!(RingBufferId::volatile(7).durability(), Durability::Volatile);
	assert_eq!(RingBufferId::persistent(7).durability(), Durability::Persistent);
	assert_eq!(TableId::volatile(7).number(), 7);
	assert_ne!(TableId::volatile(7), TableId::persistent(7));
}

#[test]
fn a_volatile_id_keeps_its_durability_through_serde() {
	// Without both fields serialized a stored operator definition reloads a volatile source as persistent.
	let table = TableId::volatile(7);
	let series = SeriesId::volatile(8);
	let ringbuffer = RingBufferId::volatile(9);
	assert_eq!(from_bytes::<TableId>(&to_stdvec(&table).unwrap()).unwrap(), table);
	assert_eq!(from_bytes::<SeriesId>(&to_stdvec(&series).unwrap()).unwrap(), series);
	assert_eq!(from_bytes::<RingBufferId>(&to_stdvec(&ringbuffer).unwrap()).unwrap(), ringbuffer);
	assert_eq!(
		from_bytes::<TableId>(&to_stdvec(&TableId::persistent(7)).unwrap()).unwrap(),
		TableId::persistent(7)
	);
}

#[test]
fn the_durability_byte_round_trips_and_an_unknown_byte_is_rejected() {
	// Without the rejection a corrupt catalog byte decodes to a durability nobody declared.
	assert_eq!(Durability::from_u8(Durability::Persistent.to_u8()), Some(Durability::Persistent));
	assert_eq!(Durability::from_u8(Durability::Volatile.to_u8()), Some(Durability::Volatile));
	assert_eq!(Durability::Persistent.to_u8(), 0);
	assert_eq!(Durability::from_u8(2), None);
}
