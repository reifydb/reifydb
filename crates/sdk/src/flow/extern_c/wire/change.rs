// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::diff_type::DiffType;

use crate::common::extern_c::wire::buffer::ExternCBuffer;

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ExternCRows {
	pub row_count: usize,

	pub rows: *const ExternCBuffer,

	pub row_numbers: *const u64,

	pub times: *const i64,

	pub times_defined: ExternCBuffer,
}

impl ExternCRows {
	pub const fn empty() -> Self {
		Self {
			row_count: 0,
			rows: core::ptr::null(),
			row_numbers: core::ptr::null(),
			times: core::ptr::null(),
			times_defined: ExternCBuffer::empty(),
		}
	}
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ExternCDiff {
	pub diff_type: DiffType,

	pub pre: ExternCRows,

	pub post: ExternCRows,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ExternCOrigin {
	pub origin: u8,
	pub id: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ExternCChange {
	pub origin: ExternCOrigin,

	pub diff_count: usize,

	pub diffs: *const ExternCDiff,

	pub version: u64,

	pub changed_at: i64,

	pub shape: ExternCBuffer,

	pub field_dictionaries: *const u64,
}

impl ExternCChange {
	pub const fn empty() -> Self {
		Self {
			origin: ExternCOrigin {
				origin: 0,
				id: 0,
			},
			diff_count: 0,
			diffs: core::ptr::null(),
			version: 0,
			changed_at: 0,
			shape: ExternCBuffer::empty(),
			field_dictionaries: core::ptr::null(),
		}
	}
}
