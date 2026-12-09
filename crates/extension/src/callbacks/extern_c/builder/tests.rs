// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::tag::ValueKind;
use reifydb_core::value::{batch::batch, column::factory};
use reifydb_sdk::{
	common::extern_c::wire::{
		callbacks::builder::{ColumnBufferHandle, EmitDiffKind},
		columns::ExternCColumns,
		status::{
			EXTERN_C_ERROR_INVALID_UTF8, EXTERN_C_ERROR_MARSHAL, EXTERN_C_ERROR_ROW_NUMBER_MISMATCH,
			EXTERN_C_OK,
		},
	},
	flow::{
		extern_c::wire::change::{ExternCChange, ExternCDiff},
		operator::{change::BorrowedChange, extern_c::binding::arena::Arena},
	},
};
use reifydb_value::value::{
	blob::Blob,
	column_view::{ColumnView, ViewData},
	constraint::{precision::Precision, scale::Scale},
	container::wide_int_array::wides,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	diff_type::DiffType,
};

use super::{
	BuilderRegistry, BuilderSlot, Handle, host_builder_acquire, host_builder_bitvec_ptr, host_builder_commit,
	host_builder_data_ptr, host_builder_emit_diff, host_builder_grow, host_builder_offsets_ptr, with_registry,
};
use crate::callbacks::extern_c::builder::{
	assemble::BuilderFailure,
	finalize::{finalize_buffer, numeric_bytes_to_vec},
};

fn decimals(texts: &[&str]) -> Vec<Decimal> {
	texts.iter().map(|t| Decimal::parse(t).unwrap()).collect()
}

fn commit_varlen(
	registry: &BuilderRegistry,
	type_code: ValueKind,
	data: &[u8],
	offsets: &[u64],
) -> (i32, *mut ColumnBufferHandle) {
	let rows = offsets.len() - 1;
	with_registry(registry, || {
		// SAFETY: a registry is installed and both copies stay within the capacity acquired for them.
		unsafe {
			let handle = host_builder_acquire(ptr::null_mut(), type_code, 0, 0, data.len().max(rows));
			ptr::copy_nonoverlapping(data.as_ptr(), host_builder_data_ptr(handle), data.len());
			ptr::copy_nonoverlapping(offsets.as_ptr(), host_builder_offsets_ptr(handle), offsets.len());
			(host_builder_commit(handle, rows), handle)
		}
	})
}

fn emit_update(registry: &BuilderRegistry, pre_rows: &[u64], post_rows: &[u64]) -> i32 {
	let (_, pre) = commit_varlen(registry, ValueKind::Utf8, b"a", &[0, 1]);
	let (_, post) = commit_varlen(registry, ValueKind::Utf8, b"b", &[0, 1]);
	let name = b"c".as_ptr();
	let len = 1usize;
	let times = vec![0i64; pre_rows.len()];
	with_registry(registry, || {
		// SAFETY: a registry is installed and every pointer is a live local valid for the count passed
		// with it.
		unsafe {
			host_builder_emit_diff(
				0,
				EmitDiffKind::Update,
				&pre,
				&name,
				&len,
				1,
				pre_rows.len(),
				pre_rows.as_ptr(),
				pre_rows.len(),
				times.as_ptr(),
				times.len(),
				&post,
				&name,
				&len,
				1,
				post_rows.len(),
				post_rows.as_ptr(),
				post_rows.len(),
				times.as_ptr(),
				times.len(),
			)
		}
	})
}

fn committed_buffer(registry: &BuilderRegistry, handle: *mut ColumnBufferHandle) -> (FieldRef, ArrayRef) {
	match registry.inner.lock().slots.remove(&Handle::decode(handle).id) {
		Some(BuilderSlot::Committed(committed)) => committed.buffer,
		_ => panic!("a successful commit must leave a committed column behind"),
	}
}

fn host_to_guest_to_host(input: (FieldRef, ArrayRef)) -> (FieldRef, ArrayRef) {
	let columns = batch(vec![input]).unwrap();
	let mut arena = Arena::new();
	let diff = ExternCDiff {
		diff_type: DiffType::Insert,
		pre: ExternCColumns::empty(),
		post: arena.marshal_columns(&columns).unwrap(),
	};
	let change = ExternCChange {
		diff_count: 1,
		diffs: &diff,
		..ExternCChange::empty()
	};
	// SAFETY: `change` points at `diff`, whose columns point into `arena` and `columns`; all outlive every read
	// below.
	let borrowed = unsafe { BorrowedChange::from_raw(&change) };
	let column =
		borrowed.diffs().next().expect("one diff").post().columns().next().expect("one column was marshalled");
	let (data, offsets, rows) = (column.data_bytes(), column.offsets(), column.row_count());
	let registry = BuilderRegistry::new();
	let (code, handle) = with_registry(&registry, || {
		// SAFETY: a registry is installed and both copies stay within the capacity acquired for them.
		unsafe {
			let handle = host_builder_acquire(
				ptr::null_mut(),
				column.type_code(),
				column.precision(),
				column.scale(),
				data.len().max(rows),
			);
			ptr::copy_nonoverlapping(data.as_ptr(), host_builder_data_ptr(handle), data.len());
			if !offsets.is_empty() {
				ptr::copy_nonoverlapping(
					offsets.as_ptr(),
					host_builder_offsets_ptr(handle),
					offsets.len(),
				);
			}
			(host_builder_commit(handle, rows), handle)
		}
	});
	assert_eq!(code, EXTERN_C_OK);
	committed_buffer(&registry, handle)
}

fn bitvec_and_offsets_capacity(registry: &BuilderRegistry, id: u64) -> (usize, usize) {
	let inner = registry.inner.lock();
	let Some(BuilderSlot::Active(active)) = inner.slots.get(&id) else {
		panic!("the builder must still be active");
	};
	(
		active.bitvec.as_ref().expect("a requested bitvec").capacity(),
		active.offsets.as_ref().expect("a var-len builder carries offsets").capacity(),
	)
}

#[test]
fn growing_a_builder_also_grows_its_bitvec_and_offsets_capacity() {
	let registry = BuilderRegistry::new();
	with_registry(&registry, || {
		// SAFETY: the registry is installed for this closure and the handle comes from
		// host_builder_acquire in it.
		unsafe {
			let handle = host_builder_acquire(ptr::null_mut(), ValueKind::Utf8, 0, 0, 2);
			assert!(
				!host_builder_bitvec_ptr(handle).is_null(),
				"precondition: the builder hands out a bitvec"
			);
			let id = Handle::decode(handle).id;
			let (bitvec_before, offsets_before) = bitvec_and_offsets_capacity(&registry, id);

			assert_eq!(
				host_builder_grow(handle, 16),
				EXTERN_C_OK,
				"a grow of an active builder must succeed"
			);

			let (bitvec_after, offsets_after) = bitvec_and_offsets_capacity(&registry, id);
			assert!(
				bitvec_after * 8 >= bitvec_before * 8 + 16,
				"the bitvec must cover the grown rows: before={bitvec_before} after={bitvec_after}"
			);
			assert!(
				offsets_after >= offsets_before + 16,
				"the offsets must cover the grown rows: before={offsets_before} after={offsets_after}"
			);
		}
	});
}

#[test]
fn int128_extremes_round_trip_through_the_host_builder() {
	let values = [i128::MIN, i128::MAX, 0, -1];
	let output = host_to_guest_to_host(factory::int128("c", values));
	let view = ColumnView::try_from(&output).unwrap();
	let ViewData::Int128(array) = view.data else {
		panic!("expected a plain Int128 column, got {:?}", view.get_type())
	};
	assert_eq!(wides::<i128>(array), values);
}

#[test]
fn uint128_past_64_bits_round_trip_through_the_host_builder() {
	let values = [1u128 << 64, u128::MAX, (1u128 << 64) - 1, 1u128 << 127, 0];
	let output = host_to_guest_to_host(factory::uint128("c", values));
	let view = ColumnView::try_from(&output).unwrap();
	let ViewData::Uint128(array) = view.data else {
		panic!("expected a plain Uint128 column, got {:?}", view.get_type())
	};
	assert_eq!(wides::<u128>(array), values);
}

#[test]
fn every_dictionary_width_round_trips_through_the_host_builder() {
	let entries = vec![
		DictionaryEntryId::U1(0),
		DictionaryEntryId::U1(u8::MAX),
		DictionaryEntryId::U2(0),
		DictionaryEntryId::U2(u16::MAX),
		DictionaryEntryId::U4(0),
		DictionaryEntryId::U4(u32::MAX),
		DictionaryEntryId::U8(0),
		DictionaryEntryId::U8(u64::MAX),
		DictionaryEntryId::U16(0),
		DictionaryEntryId::U16(u128::MAX),
	];
	let output = host_to_guest_to_host(factory::dictionary_id("c", entries.clone()));
	assert_eq!(output, factory::dictionary_id("", entries));
}

#[test]
fn guest_utf8_round_trips_through_checked_construction() {
	let registry = BuilderRegistry::new();
	let (code, handle) = commit_varlen(&registry, ValueKind::Utf8, "abcdéf".as_bytes(), &[0, 1, 3, 7]);
	assert_eq!(code, EXTERN_C_OK);
	assert_eq!(committed_buffer(&registry, handle), factory::utf8("", ["a", "bc", "déf"]));
}

#[test]
fn guest_blob_round_trips_through_checked_construction() {
	let registry = BuilderRegistry::new();
	let (code, handle) = commit_varlen(&registry, ValueKind::Blob, &[0xff, 1, 2, 0xfe], &[0, 1, 1, 4]);
	assert_eq!(code, EXTERN_C_OK);
	assert_eq!(
		committed_buffer(&registry, handle),
		factory::blob("", [Blob::new(vec![0xff]), Blob::new(vec![]), Blob::new(vec![1, 2, 0xfe])])
	);
}

#[test]
fn an_update_that_changes_its_row_number_is_rejected_without_a_diff() {
	let registry = BuilderRegistry::new();
	assert_eq!(emit_update(&registry, &[1], &[2]), EXTERN_C_ERROR_ROW_NUMBER_MISMATCH);
	assert!(registry.inner.lock().accumulator.is_empty(), "a rejected update must not emit a diff");
}

#[test]
fn an_update_that_keeps_its_row_number_is_emitted() {
	let registry = BuilderRegistry::new();
	assert_eq!(emit_update(&registry, &[1], &[1]), EXTERN_C_OK);
	assert_eq!(registry.inner.lock().accumulator.len(), 1, "a well formed update emits exactly one diff");
}

#[test]
fn guest_invalid_utf8_is_rejected_without_a_column() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_varlen(&registry, ValueKind::Utf8, &[b'a', 0xff, 0xfe], &[0, 1, 3]);
	assert_eq!(code, EXTERN_C_ERROR_INVALID_UTF8);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a column behind");
}

#[test]
fn guest_utf8_offset_inside_a_char_is_rejected_without_a_column() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_varlen(&registry, ValueKind::Utf8, "é".as_bytes(), &[0, 1, 2]);
	assert_eq!(code, EXTERN_C_ERROR_INVALID_UTF8);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a column behind");
}

#[test]
fn guest_utf8_non_monotonic_offsets_are_a_marshal_error() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_varlen(&registry, ValueKind::Utf8, b"abc", &[0, 3, 1]);
	assert_eq!(code, EXTERN_C_ERROR_MARSHAL);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a column behind");
}

#[test]
fn guest_blob_non_monotonic_offsets_are_a_marshal_error() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_varlen(&registry, ValueKind::Blob, &[1, 2, 3], &[0, 3, 1]);
	assert_eq!(code, EXTERN_C_ERROR_MARSHAL);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a column behind");
}

#[test]
fn utf8_last_offset_past_the_data_is_a_marshal_error() {
	let result = finalize_buffer(ValueKind::Utf8, None, b"ab".to_vec(), Some(vec![0, 1, 5]), None, 2);
	assert_eq!(result.err(), Some(BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL)));
}

#[test]
fn blob_last_offset_past_the_data_is_a_marshal_error() {
	let result = finalize_buffer(ValueKind::Blob, None, vec![1, 2], Some(vec![0, 1, 5]), None, 2);
	assert_eq!(result.err(), Some(BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL)));
}

#[test]
fn utf8_offset_beyond_i64_is_a_marshal_error() {
	let result = finalize_buffer(ValueKind::Utf8, None, b"ab".to_vec(), Some(vec![0, u64::MAX]), None, 1);
	assert_eq!(result.err(), Some(BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL)));
}

#[test]
fn guest_bool_column_serializes_like_an_equal_host_column() {
	let guest = finalize_buffer(ValueKind::Bool, None, vec![5, 0, 0], None, None, 3).expect("a Bool column");
	let host = factory::bool("", [true, false, true]);
	assert_eq!(guest, host);
	assert_eq!(guest.1.to_data().buffers(), host.1.to_data().buffers());
	let view = ColumnView::try_from(&guest).unwrap();
	let ViewData::Bool(bits) = view.data else {
		panic!("expected a Bool column, got {:?}", view.get_type())
	};
	assert_eq!(bits.values().inner().len(), 1, "3 rows must pack into exactly ceil(3 / 8) bytes");
}

#[test]
fn int128_rows_copy_out_of_a_byte_buffer_at_any_alignment() {
	let values = [i128::MIN, 1, i128::MAX];
	let bytes: Vec<u8> = [0u8].into_iter().chain(values.iter().flat_map(|v| v.to_ne_bytes())).collect();
	assert_eq!(numeric_bytes_to_vec::<i128>(&bytes[1..], values.len()), Some(values.to_vec()));
}

#[test]
fn decimal_at_both_widths_round_trips_through_the_host_builder() {
	let (narrow, narrow_scale) = (Precision::new(38), Scale::new(10));
	let narrow_values = decimals(&["9999999999999999999999999999.9999999999", "-0.0000000001", "0", "12.5"]);
	let output = host_to_guest_to_host(factory::decimal("c", narrow, narrow_scale, narrow_values.clone()));
	assert_eq!(output, factory::decimal("", narrow, narrow_scale, narrow_values));

	let (wide, wide_scale) = (Precision::MAX, Scale::new(20));
	let wide_values = decimals(&[
		"99999999999999999999999999999999999999999999999999999999.99999999999999999999",
		"-99999999999999999999999999999999999999999999999999999999.99999999999999999999",
		"0.00000000000000000001",
	]);
	let output = host_to_guest_to_host(factory::decimal("c", wide, wide_scale, wide_values.clone()));
	assert_eq!(output, factory::decimal("", wide, wide_scale, wide_values));
}

#[test]
fn family_acquire_with_invalid_precision_or_scale_returns_null() {
	let registry = BuilderRegistry::new();
	let bad = [(ValueKind::Decimal, 10, 11), (ValueKind::Decimal, 0, 0)];
	for (kind, precision, scale) in bad {
		// SAFETY: a registry is installed and nothing is written through the handle.
		let handle = with_registry(&registry, || unsafe {
			host_builder_acquire(ptr::null_mut(), kind, precision, scale, 4)
		});
		assert!(handle.is_null(), "{kind:?} with precision {precision} and scale {scale} must be rejected");
	}
	assert!(registry.inner.lock().slots.is_empty(), "a rejected acquire must not leave a builder behind");
}

#[test]
fn family_cell_with_more_digits_than_the_precision_is_a_marshal_error() {
	let precision = Precision::new(5);
	let mut cells = 100_000i128.to_le_bytes().to_vec();
	cells.extend_from_slice(&7i128.to_le_bytes());
	let kind = ValueKind::Decimal;
	let result = finalize_buffer(kind, Some((precision, Scale::MIN)), cells.clone(), None, None, 2);
	assert_eq!(
		result.err(),
		Some(BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL)),
		"{kind:?} must reject a 6 digit cell"
	);
}
