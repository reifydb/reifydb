// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use reifydb_sdk::common::extern_c::wire::{
	callbacks::builder::{EMIT_TARGET_ALL, EmitDiffKind, RowArenaHandle},
	status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_ROW_NUMBER_MISMATCH, EXTERN_C_OK},
};

use super::{
	BuilderRegistry, host_builder_acquire, host_builder_commit, host_builder_data_ptr, host_builder_emit_diff,
	host_builder_offsets_ptr, with_registry,
};

fn commit_rows(registry: &BuilderRegistry, data: &[u8], offsets: &[u64]) -> (i32, *mut RowArenaHandle) {
	let rows = offsets.len() - 1;
	with_registry(registry, || {
		// SAFETY: a registry is installed and both copies stay within the capacity acquired for them.
		unsafe {
			let handle = host_builder_acquire(ptr::null_mut(), rows, data.len());
			ptr::copy_nonoverlapping(data.as_ptr(), host_builder_data_ptr(handle), data.len());
			ptr::copy_nonoverlapping(offsets.as_ptr(), host_builder_offsets_ptr(handle), offsets.len());
			(host_builder_commit(handle, rows), handle)
		}
	})
}

fn emit_update(registry: &BuilderRegistry, pre_rows: &[u64], post_rows: &[u64]) -> i32 {
	let (_, pre) = commit_rows(registry, b"a", &[0, 1]);
	let (_, post) = commit_rows(registry, b"b", &[0, 1]);
	let pre_times = vec![0i64; pre_rows.len()];
	let post_times = vec![0i64; post_rows.len()];
	with_registry(registry, || {
		// SAFETY: a registry is installed and every pointer is a live local valid for the count passed
		// with it.
		unsafe {
			host_builder_emit_diff(
				EmitDiffKind::Update,
				EMIT_TARGET_ALL,
				pre,
				pre_rows.as_ptr(),
				pre_times.as_ptr(),
				pre_rows.len(),
				post,
				post_rows.as_ptr(),
				post_times.as_ptr(),
				post_rows.len(),
			)
		}
	})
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
fn guest_non_monotonic_offsets_are_rejected_at_commit() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_rows(&registry, b"abc", &[0, 3, 1]);
	assert_eq!(code, EXTERN_C_ERROR_INTERNAL);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a row arena behind");
}

#[test]
fn last_offset_past_the_data_is_rejected_at_commit() {
	let registry = BuilderRegistry::new();
	let (code, _) = commit_rows(&registry, b"ab", &[0, 1, 5]);
	assert_eq!(code, EXTERN_C_ERROR_INTERNAL);
	assert!(registry.inner.lock().slots.is_empty(), "a rejected commit must not leave a row arena behind");
}
