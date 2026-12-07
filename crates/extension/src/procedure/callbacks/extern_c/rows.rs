// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, ffi::c_void, slice};

use reifydb_sdk::common::extern_c::wire::status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK};

pub enum RowSink {
	Empty,
	Rows(Vec<u8>),
	Twice,
}

thread_local! {
	static ROW_SINKS: RefCell<Vec<RowSink>> = const { RefCell::new(Vec::new()) };
}

pub fn with_row_sink<R>(f: impl FnOnce() -> R) -> (R, RowSink) {
	ROW_SINKS.with(|sinks| sinks.borrow_mut().push(RowSink::Empty));
	let result = f();
	let sink = ROW_SINKS
		.with(|sinks| sinks.borrow_mut().pop())
		.expect("the row sink pushed for this call is still on the stack");
	(result, sink)
}

/// # Safety
///
/// - `ptr` must be valid for reading `len` bytes, or null if `len` is 0.
pub unsafe extern "C" fn host_rows_emit(_ctx: *mut c_void, ptr: *const u8, len: usize) -> i32 {
	if ptr.is_null() && len > 0 {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let bytes: &[u8] = if len == 0 {
		&[]
	} else {
		// SAFETY: ptr is non-null here and the caller keeps it readable for len bytes for this call.
		unsafe { slice::from_raw_parts(ptr, len) }
	};
	ROW_SINKS.with(|sinks| {
		let mut sinks = sinks.borrow_mut();
		let Some(sink) = sinks.last_mut() else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match sink {
			RowSink::Empty => {
				*sink = RowSink::Rows(bytes.to_vec());
				EXTERN_C_OK
			}
			RowSink::Rows(_) | RowSink::Twice => {
				*sink = RowSink::Twice;
				EXTERN_C_ERROR_INTERNAL
			}
		}
	})
}
