// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::ffi::c_void;

pub const EMIT_TARGET_ALL: u32 = u32::MAX;

pub type RowArenaHandle = c_void;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmitDiffKind {
	Insert = 0,
	Update = 1,
	Remove = 2,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct BuilderCallbacks {
	pub acquire: unsafe extern "C" fn(ctx: *mut c_void, rows: usize, bytes: usize) -> *mut RowArenaHandle,

	pub data_ptr: unsafe extern "C" fn(handle: *mut RowArenaHandle) -> *mut u8,

	pub offsets_ptr: unsafe extern "C" fn(handle: *mut RowArenaHandle) -> *mut u64,

	pub commit: unsafe extern "C" fn(handle: *mut RowArenaHandle, rows: usize) -> i32,

	pub emit_diff: unsafe extern "C" fn(
		kind: EmitDiffKind,
		target: u32,
		pre: *mut RowArenaHandle,
		pre_row_numbers: *const u64,
		pre_times: *const i64,
		pre_len: usize,
		post: *mut RowArenaHandle,
		post_row_numbers: *const u64,
		post_times: *const i64,
		post_len: usize,
	) -> i32,
}
