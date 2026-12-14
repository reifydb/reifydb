// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, collections::HashMap, ffi::c_void, mem, ptr, slice};

use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sdk::common::extern_c::wire::{
	callbacks::builder::{EmitDiffKind, RowArenaHandle},
	status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_ERROR_ROW_NUMBER_MISMATCH, EXTERN_C_OK},
};

pub struct BuilderRegistry {
	inner: Mutex<RegistryInner>,
}

struct RegistryInner {
	slots: HashMap<u64, ArenaSlot>,

	accumulator: Vec<EmittedDiff>,

	next_id: u64,
}

enum ArenaSlot {
	Active(RowArena),

	Committed(RowArena),
}

struct RowArena {
	data: Vec<u8>,
	offsets: Vec<u64>,
}

pub struct EmittedRows {
	pub data: Vec<u8>,
	pub offsets: Vec<u64>,
	pub row_numbers: Vec<u64>,
	pub times: Vec<i64>,
}

impl EmittedRows {
	pub fn len(&self) -> usize {
		self.row_numbers.len()
	}

	pub fn is_empty(&self) -> bool {
		self.row_numbers.is_empty()
	}

	pub fn row(&self, index: usize) -> &[u8] {
		&self.data[self.offsets[index] as usize..self.offsets[index + 1] as usize]
	}
}

pub struct EmittedDiff {
	pub kind: EmitDiffKind,
	pub target: u32,
	pub pre: Option<EmittedRows>,
	pub post: Option<EmittedRows>,
}

impl Default for BuilderRegistry {
	fn default() -> Self {
		Self::new()
	}
}

impl BuilderRegistry {
	pub fn new() -> Self {
		Self {
			inner: Mutex::new(RegistryInner {
				slots: HashMap::new(),
				accumulator: Vec::new(),
				next_id: 1,
			}),
		}
	}

	pub fn drain(&self) -> Vec<EmittedDiff> {
		let mut inner = self.inner.lock();
		inner.slots.clear();
		mem::take(&mut inner.accumulator)
	}
}

impl RegistryInner {
	fn take_committed(&mut self, handle: *mut RowArenaHandle, len: usize) -> Result<Option<RowArena>, i32> {
		if handle.is_null() {
			return match len {
				0 => Ok(None),
				_ => Err(EXTERN_C_ERROR_NULL_PTR),
			};
		}
		match self.slots.remove(&(handle as u64)) {
			Some(ArenaSlot::Committed(arena)) if arena.offsets.len() == len + 1 => Ok(Some(arena)),
			_ => Err(EXTERN_C_ERROR_INTERNAL),
		}
	}
}

fn current_registry() -> Option<&'static BuilderRegistry> {
	REGISTRY.with(|cell| cell.get())
}

thread_local! {
	static REGISTRY: Cell<Option<&'static BuilderRegistry>> = const { Cell::new(None) };
}

pub fn with_registry<R>(registry: &BuilderRegistry, f: impl FnOnce() -> R) -> R {
	// SAFETY: the 'static is confined to this frame - the thread-local is restored before returning.
	let extended: &'static BuilderRegistry = unsafe { mem::transmute(registry) };
	let prev = REGISTRY.with(|cell| cell.replace(Some(extended)));
	let result = f();
	REGISTRY.with(|cell| cell.set(prev));
	result
}

/// # Safety
/// `_ctx` may be null; it is not read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_acquire(_ctx: *mut c_void, rows: usize, bytes: usize) -> *mut RowArenaHandle {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	let Some(offsets) = rows.checked_add(1) else {
		return ptr::null_mut();
	};
	let mut inner = registry.inner.lock();
	let id = inner.next_id;
	inner.next_id = inner.next_id.checked_add(1).unwrap_or(1);
	inner.slots.insert(
		id,
		ArenaSlot::Active(RowArena {
			data: vec![0; bytes],
			offsets: vec![0; offsets],
		}),
	);
	id as *mut RowArenaHandle
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_data_ptr(handle: *mut RowArenaHandle) -> *mut u8 {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	match registry.inner.lock().slots.get_mut(&(handle as u64)) {
		Some(ArenaSlot::Active(arena)) => arena.data.as_mut_ptr(),
		_ => ptr::null_mut(),
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_offsets_ptr(handle: *mut RowArenaHandle) -> *mut u64 {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	match registry.inner.lock().slots.get_mut(&(handle as u64)) {
		Some(ArenaSlot::Active(arena)) => arena.offsets.as_mut_ptr(),
		_ => ptr::null_mut(),
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_commit(handle: *mut RowArenaHandle, rows: usize) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	let mut inner = registry.inner.lock();
	let id = handle as u64;
	let Some(ArenaSlot::Active(mut arena)) = inner.slots.remove(&id) else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	let is_well_formed = arena.offsets.len() == rows + 1
		&& arena.offsets[0] == 0
		&& arena.offsets.windows(2).all(|pair| pair[0] <= pair[1])
		&& arena.offsets[rows] as usize <= arena.data.len();
	if !is_well_formed {
		return EXTERN_C_ERROR_INTERNAL;
	}
	arena.data.truncate(arena.offsets[rows] as usize);
	inner.slots.insert(id, ArenaSlot::Committed(arena));
	EXTERN_C_OK
}

/// # Safety
/// Each handle must be a committed value from `host_builder_acquire`, or null with a zero length; each
/// row number and time pointer must be valid for its side's length, or null when that length is zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_emit_diff(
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
) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	// SAFETY: the caller guarantees each pointer covers its side's length or is null with length zero.
	let sides = unsafe {
		(read_side(pre_row_numbers, pre_times, pre_len), read_side(post_row_numbers, post_times, post_len))
	};
	let ((pre_row_numbers, pre_times), (post_row_numbers, post_times)) = match sides {
		(Ok(pre), Ok(post)) => (pre, post),
		(Err(code), _) | (_, Err(code)) => return code,
	};
	if matches!(kind, EmitDiffKind::Update) && pre_row_numbers != post_row_numbers {
		return EXTERN_C_ERROR_ROW_NUMBER_MISMATCH;
	}
	let mut inner = registry.inner.lock();
	let pre = match inner.take_committed(pre, pre_len) {
		Ok(arena) => arena,
		Err(code) => return code,
	};
	let post = match inner.take_committed(post, post_len) {
		Ok(arena) => arena,
		Err(code) => return code,
	};
	let emitted = |arena: Option<RowArena>, row_numbers: &[u64], times: &[i64]| {
		arena.map(|arena| EmittedRows {
			data: arena.data,
			offsets: arena.offsets,
			row_numbers: row_numbers.to_vec(),
			times: times.to_vec(),
		})
	};
	let diff = EmittedDiff {
		kind,
		target,
		pre: emitted(pre, pre_row_numbers, pre_times),
		post: emitted(post, post_row_numbers, post_times),
	};
	inner.accumulator.push(diff);
	EXTERN_C_OK
}

/// # Safety
/// `row_numbers` and `times` must each be valid for `len` reads, or null when `len` is zero.
unsafe fn read_side<'a>(row_numbers: *const u64, times: *const i64, len: usize) -> Result<(&'a [u64], &'a [i64]), i32> {
	if len == 0 {
		return Ok((&[], &[]));
	}
	if row_numbers.is_null() || times.is_null() {
		return Err(EXTERN_C_ERROR_NULL_PTR);
	}
	// SAFETY: both pointers are non-null here and the caller guarantees `len` initialized elements each.
	Ok(unsafe { (slice::from_raw_parts(row_numbers, len), slice::from_raw_parts(times, len)) })
}

#[cfg(test)]
mod tests;
