// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::ffi::c_void;

use crate::common::extern_c::wire::callbacks::{memory::MemoryCallbacks, rql::RqlCallbacks};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ProcedureCallbacks {
	pub memory: MemoryCallbacks,

	pub rql: RqlCallbacks,

	pub rows: RowCallbacks,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RowCallbacks {
	pub emit: unsafe extern "C" fn(ctx: *mut c_void, ptr: *const u8, len: usize) -> i32,
}
