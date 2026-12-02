// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use crate::interface::catalog::id::{
	buffer::{RingBufferId, SeriesId},
	column::ColumnId,
};

const USER_ID_START: u64 = 16385;

fn reserved_series_ids() -> [SeriesId; 8] {
	[
		SeriesId::RUNTIME_MEMORY_SNAPSHOTS,
		SeriesId::RUNTIME_MVCC_SNAPSHOTS,
		SeriesId::RUNTIME_OPERATORS_SNAPSHOTS,
		SeriesId::INSTRUMENTS_SNAPSHOTS,
		SeriesId::PROFILER_SPANS_SNAPSHOTS,
		SeriesId::EPOCH_SNAPSHOTS,
		SeriesId::LIFECYCLE_SNAPSHOTS,
		SeriesId::STORAGE_SNAPSHOTS,
	]
}

fn reserved_column_arrays() -> [&'static [ColumnId]; 8] {
	[
		&ColumnId::RUNTIME_MEMORY_SNAPSHOTS_COLUMNS,
		&ColumnId::RUNTIME_MVCC_SNAPSHOTS_COLUMNS,
		&ColumnId::RUNTIME_OPERATORS_SNAPSHOTS_COLUMNS,
		&ColumnId::INSTRUMENTS_SNAPSHOTS_COLUMNS,
		&ColumnId::PROFILER_SPANS_SNAPSHOTS_COLUMNS,
		&ColumnId::EPOCH_SNAPSHOTS_COLUMNS,
		&ColumnId::LIFECYCLE_SNAPSHOTS_COLUMNS,
		&ColumnId::STORAGE_SNAPSHOTS_COLUMNS,
	]
}

#[test]
fn system_series_ids_are_reserved_unique_and_below_user_range() {
	let mut seen = HashSet::new();
	assert!(seen.insert(RingBufferId::REQUEST_HISTORY.0), "ringbuffer source id setup");
	assert!(seen.insert(RingBufferId::STATEMENT_STATS.0), "ringbuffer source id setup");

	for id in reserved_series_ids() {
		assert!(id.0 < USER_ID_START, "system series id {} leaks into the user range", id.0);
		assert!(seen.insert(id.0), "system series id {} collides with another reserved source id", id.0);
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

	assert_eq!(count, 4 * 6 + 16 + 7 + 10 + 14, "expected exactly 71 reserved system column ids");
}

#[test]
fn snapshot_column_arrays_have_expected_widths() {
	let arrays = reserved_column_arrays();
	for array in &arrays[..4] {
		assert_eq!(array.len(), 6, "long-format snapshot series must declare 6 column ids");
	}
	assert_eq!(arrays[4].len(), 16, "spans snapshot series must declare 16 column ids");
	assert_eq!(arrays[5].len(), 7, "epoch snapshot series must declare 7 column ids");
	assert_eq!(arrays[6].len(), 10, "lifecycle snapshot series must declare 10 column ids");
	assert_eq!(arrays[7].len(), 14, "storage snapshot series must declare 14 column ids");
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
