// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sdk::common::extern_c::wire::status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_OK};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::callbacks::extern_c::builder::{
	ActiveBuilder, BuilderSlot, CommittedBuilder, Handle, RegistryInner,
	assemble::{BuilderFailure, is_var_len},
	finalize::finalize_buffer,
};

impl RegistryInner {
	pub(crate) fn stash_failure(&mut self, err: ValueError) -> i32 {
		if self.failure.is_none() {
			self.failure = Some(err);
		}
		EXTERN_C_ERROR_INTERNAL
	}

	#[inline]
	pub(crate) fn take_active(&mut self, h: Handle) -> Result<ActiveBuilder, i32> {
		let slot = match self.slots.remove(&h.id) {
			Some(slot) => slot,
			None => return Err(EXTERN_C_ERROR_INTERNAL),
		};
		match slot {
			BuilderSlot::Active(a) if a.generation == h.generation => Ok(a),
			other => {
				self.slots.insert(h.id, other);
				Err(EXTERN_C_ERROR_INTERNAL)
			}
		}
	}

	#[inline]
	pub(crate) fn store_committed(&mut self, h: Handle, active: ActiveBuilder, written_count: usize) -> i32 {
		let buffer = match finalize_buffer(
			active.type_code,
			active.family,
			active.data,
			active.offsets,
			active.bitvec,
			written_count,
		) {
			Ok(b) => b,
			Err(BuilderFailure::Code(code)) => return code,
			Err(BuilderFailure::Engine(err)) => return self.stash_failure(err),
		};
		self.slots.insert(
			h.id,
			BuilderSlot::Committed(CommittedBuilder {
				type_code: active.type_code,
				buffer,
				row_count: written_count,
			}),
		);
		EXTERN_C_OK
	}
}

impl ActiveBuilder {
	#[inline]
	pub(crate) fn set_committed_lengths(&mut self, written_count: usize) -> Result<(), i32> {
		reifydb_assertions! {
			let var_len = is_var_len(self.type_code);
			assert!(
				!var_len || self.offsets.is_some(),
				"var-len builder (type_code {:?}) committed without an offsets vector; \
				 host_builder_acquire allocates offsets for every var-len type, so a missing \
				 offsets here would silently set data_byte_len to 0 and truncate the column to empty",
				self.type_code
			);
		}

		let elem = self.elem_size;

		if let Some(offsets) = self.offsets.as_mut() {
			let offsets_len = written_count + 1;
			if offsets_len > offsets.capacity() {
				return Err(EXTERN_C_ERROR_INTERNAL);
			}
			// SAFETY: within capacity (checked) and the guest filled every slot before commit.
			unsafe {
				offsets.set_len(offsets_len);
			}
		}
		let data_byte_len = if is_var_len(self.type_code) {
			match self.offsets.as_ref() {
				Some(o) if !o.is_empty() => *o.last().unwrap() as usize,
				_ => 0,
			}
		} else {
			written_count.saturating_mul(elem)
		};
		if data_byte_len > self.data.capacity() {
			return Err(EXTERN_C_ERROR_INTERNAL);
		}
		// SAFETY: within capacity (checked) and the guest wrote that many bytes before commit.
		unsafe {
			self.data.set_len(data_byte_len);
		}
		if let Some(bitvec) = self.bitvec.as_mut() {
			let needed = written_count.div_ceil(8);
			if needed > bitvec.capacity() {
				return Err(EXTERN_C_ERROR_INTERNAL);
			}
			// SAFETY: within capacity (checked) and the guest wrote the bits before commit.
			unsafe {
				bitvec.set_len(needed);
			}
		}
		Ok(())
	}
}
