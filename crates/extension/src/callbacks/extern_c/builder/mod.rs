// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, collections::HashMap, ffi::c_void, mem, ptr, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::tag::ValueKind;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sdk::common::{
	extern_c::wire::{
		callbacks::builder::{ColumnBufferHandle, EmitDiffKind},
		status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_ROW_NUMBER_MISMATCH, EXTERN_C_OK},
	},
	family::{cell_width, family_params, is_family},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		constraint::{precision::Precision, scale::Scale},
		datetime::DateTime,
		dictionary::DictionaryId,
		value_type::field::{from_field, to_field},
	},
};

use crate::callbacks::extern_c::builder::assemble::{
	ColumnsPtrs, assemble_columns_opt, elem_size_for, is_var_len, row_numbers_of,
};

mod assemble;
mod finalize;
pub(crate) mod passed;
mod slots;

pub struct BuilderRegistry {
	inner: Mutex<RegistryInner>,
}

struct RegistryInner {
	slots: HashMap<u64, BuilderSlot>,

	accumulator: Vec<EmittedDiff>,

	next_id: u64,

	failure: Option<ValueError>,
}

enum BuilderSlot {
	Active(ActiveBuilder),

	Committed(CommittedBuilder),
}

pub struct ActiveBuilder {
	pub type_code: ValueKind,
	pub family: Option<(Precision, Scale)>,
	pub elem_size: usize,
	pub data: Vec<u8>,
	pub offsets: Option<Vec<u64>>,
	pub bitvec: Option<Vec<u8>>,

	pub generation: u64,
}

pub struct CommittedBuilder {
	pub type_code: ValueKind,
	pub buffer: (FieldRef, ArrayRef),
	pub row_count: usize,
}

pub struct EmittedDiff {
	pub kind: EmitDiffKind,
	pub pre: Option<RecordBatch>,
	pub post: Option<RecordBatch>,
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
				failure: None,
			}),
		}
	}

	pub fn drain(&self) -> Vec<EmittedDiff> {
		let mut inner = self.inner.lock();
		inner.slots.clear();
		inner.failure = None;
		mem::take(&mut inner.accumulator)
	}

	pub fn take_failure(&self) -> Option<ValueError> {
		self.inner.lock().failure.take()
	}
}

#[derive(Clone, Copy)]
struct Handle {
	id: u64,
	generation: u64,
}

impl Handle {
	fn encode(self) -> *mut ColumnBufferHandle {
		reifydb_assertions! {
			assert!(self.id != 0, "handle id 0 reserved");
		}

		assert!(self.id < (1 << 48), "handle id overflow");
		assert!(self.generation < (1 << 16), "handle generation overflow");
		let packed = self.id | (self.generation << 48);
		packed as *mut ColumnBufferHandle
	}

	fn decode(ptr: *mut ColumnBufferHandle) -> Self {
		let packed = ptr as u64;
		Self {
			id: packed & ((1 << 48) - 1),
			generation: packed >> 48,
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
/// `_ctx` may be null; all pointer access is guarded internally.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_acquire(
	_ctx: *mut c_void,
	type_code: ValueKind,
	precision: u8,
	scale: u8,
	capacity: usize,
) -> *mut ColumnBufferHandle {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	let family = if is_family(type_code) {
		match family_params(type_code, precision, scale) {
			Some(params) => Some(params),
			None => return ptr::null_mut(),
		}
	} else {
		None
	};
	let elem_size = match family {
		Some((precision, _)) => cell_width(precision),
		None => elem_size_for(type_code),
	};
	let mut inner = registry.inner.lock();
	let id = inner.next_id;
	inner.next_id = inner.next_id.checked_add(1).unwrap_or(1);

	let initial_data_capacity = capacity.saturating_mul(elem_size);
	let active = ActiveBuilder {
		type_code,
		family,
		elem_size,
		data: Vec::with_capacity(initial_data_capacity),
		offsets: if is_var_len(type_code) {
			let mut o = Vec::with_capacity(capacity + 1);
			o.push(0u64);
			Some(o)
		} else {
			None
		},
		bitvec: None,
		generation: 1,
	};
	let handle = Handle {
		id,
		generation: 1,
	};
	inner.slots.insert(id, BuilderSlot::Active(active));
	handle.encode()
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null. The returned pointer is
/// invalidated by the next call to `host_builder_grow` on the same handle; the caller must re-fetch it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_data_ptr(handle: *mut ColumnBufferHandle) -> *mut u8 {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	match inner.slots.get_mut(&h.id) {
		Some(BuilderSlot::Active(active)) if active.generation == h.generation => active.data.as_mut_ptr(),
		_ => ptr::null_mut(),
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null. The returned pointer is
/// invalidated by the next call to `host_builder_grow` on the same handle; the caller must re-fetch it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_offsets_ptr(handle: *mut ColumnBufferHandle) -> *mut u64 {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	match inner.slots.get_mut(&h.id) {
		Some(BuilderSlot::Active(active)) if active.generation == h.generation => match &mut active.offsets {
			Some(offsets) => offsets.as_mut_ptr(),
			None => ptr::null_mut(),
		},
		_ => ptr::null_mut(),
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null. The returned pointer is
/// invalidated by the next call to `host_builder_grow` on the same handle; the caller must re-fetch it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_bitvec_ptr(handle: *mut ColumnBufferHandle) -> *mut u8 {
	let Some(registry) = current_registry() else {
		return ptr::null_mut();
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	match inner.slots.get_mut(&h.id) {
		Some(BuilderSlot::Active(active)) if active.generation == h.generation => {
			if active.bitvec.is_none() {
				let elem_cap = active.data.capacity() / active.elem_size.max(1);
				active.bitvec = Some(vec![0u8; elem_cap.div_ceil(8)]);
			}
			active.bitvec.as_mut().unwrap().as_mut_ptr()
		}
		_ => ptr::null_mut(),
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null. A successful grow may
/// reallocate the builder's buffers, invalidating any pointer obtained before this call from
/// `host_builder_data_ptr`, `host_builder_offsets_ptr`, or `host_builder_bitvec_ptr`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_grow(handle: *mut ColumnBufferHandle, additional: usize) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	match inner.slots.get_mut(&h.id) {
		Some(BuilderSlot::Active(active)) if active.generation == h.generation => {
			let elem = active.elem_size;
			let extra_bytes = additional.saturating_mul(elem);
			let target_cap = active.data.capacity().saturating_add(extra_bytes);
			let needed_reserve = target_cap.saturating_sub(active.data.len());
			active.data.reserve(needed_reserve);
			if let Some(offsets) = active.offsets.as_mut() {
				let target_off_cap = offsets.capacity().saturating_add(additional);
				let needed_off_reserve = target_off_cap.saturating_sub(offsets.len());
				offsets.reserve(needed_off_reserve);
			}
			if let Some(bitvec) = active.bitvec.as_mut() {
				let needed_bytes = (additional + active.data.len() / elem.max(1)).div_ceil(8);
				if bitvec.len() < needed_bytes {
					bitvec.resize(needed_bytes, 0);
				}
			}
			EXTERN_C_OK
		}
		_ => EXTERN_C_ERROR_INTERNAL,
	}
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_bind_dictionary(handle: *mut ColumnBufferHandle, dictionary: u64) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	let Some(BuilderSlot::Committed(committed)) = inner.slots.get_mut(&h.id) else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	if committed.type_code != ValueKind::DictionaryId {
		return EXTERN_C_ERROR_INTERNAL;
	}
	let (field, array) = &committed.buffer;
	let Ok(mut field_type) = from_field(field) else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	field_type.dictionary_id = Some(DictionaryId(dictionary));
	committed.buffer = (Arc::new(to_field(field.name(), &field_type)), array.clone());
	EXTERN_C_OK
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_commit(handle: *mut ColumnBufferHandle, written_count: usize) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();

	let mut active = match inner.take_active(h) {
		Ok(active) => active,
		Err(code) => return code,
	};
	if let Err(code) = active.set_committed_lengths(written_count) {
		return code;
	}
	inner.store_committed(h, active, written_count)
}

/// # Safety
/// `handle` must be a value returned by `host_builder_acquire`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_release(handle: *mut ColumnBufferHandle) {
	let Some(registry) = current_registry() else {
		return;
	};
	let h = Handle::decode(handle);
	let mut inner = registry.inner.lock();
	inner.slots.remove(&h.id);
}

/// # Safety
/// All handle/name pointer arrays must be valid for the given counts, or null when the
/// corresponding count is zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn host_builder_emit_diff(
	batch_time_nanos: i64,
	kind: EmitDiffKind,
	pre_handles_ptr: *const *mut ColumnBufferHandle,
	pre_name_ptrs: *const *const u8,
	pre_name_lens: *const usize,
	pre_count: usize,
	pre_row_count: usize,
	pre_row_numbers_ptr: *const u64,
	pre_row_numbers_len: usize,
	pre_times_ptr: *const i64,
	pre_times_len: usize,
	post_handles_ptr: *const *mut ColumnBufferHandle,
	post_name_ptrs: *const *const u8,
	post_name_lens: *const usize,
	post_count: usize,
	post_row_count: usize,
	post_row_numbers_ptr: *const u64,
	post_row_numbers_len: usize,
	post_times_ptr: *const i64,
	post_times_len: usize,
) -> i32 {
	let Some(registry) = current_registry() else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	if matches!(kind, EmitDiffKind::Update) {
		let pre_rows = match row_numbers_of(pre_row_numbers_ptr, pre_row_numbers_len) {
			Ok(rows) => rows,
			Err(code) => return code,
		};
		let post_rows = match row_numbers_of(post_row_numbers_ptr, post_row_numbers_len) {
			Ok(rows) => rows,
			Err(code) => return code,
		};
		if pre_rows != post_rows {
			return EXTERN_C_ERROR_ROW_NUMBER_MISMATCH;
		}
	}

	let mut inner = registry.inner.lock();
	let batch_time = DateTime::from_nanos(batch_time_nanos);

	let pre_columns = match assemble_columns_opt(
		&mut inner,
		ColumnsPtrs {
			handles: pre_handles_ptr,
			names: pre_name_ptrs,
			name_lens: pre_name_lens,
			count: pre_count,
		},
		pre_row_count,
		pre_row_numbers_ptr,
		pre_row_numbers_len,
		pre_times_ptr,
		pre_times_len,
		batch_time,
	) {
		Ok(c) => c,
		Err(code) => return code,
	};
	let post_columns = match assemble_columns_opt(
		&mut inner,
		ColumnsPtrs {
			handles: post_handles_ptr,
			names: post_name_ptrs,
			name_lens: post_name_lens,
			count: post_count,
		},
		post_row_count,
		post_row_numbers_ptr,
		post_row_numbers_len,
		post_times_ptr,
		post_times_len,
		batch_time,
	) {
		Ok(c) => c,
		Err(code) => return code,
	};

	inner.accumulator.push(EmittedDiff {
		kind,
		pre: pre_columns,
		post: post_columns,
	});
	EXTERN_C_OK
}

#[cfg(test)]
mod tests;
