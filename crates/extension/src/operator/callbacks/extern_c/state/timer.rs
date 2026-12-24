// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_raw_parts;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::state::timer::{TimerKind, TimerMove};
use reifydb_sdk::{
	common::extern_c::wire::status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK},
	flow::operator::extern_c::wire::{context::ExternCContextRaw, state::ExternCTimerMove},
};
use reifydb_value::value::datetime::DateTime;

use crate::operator::callbacks::extern_c::context::{stash_failure, target_host};

pub(crate) extern "C" fn host_arm_timer(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	due_bits: u64,
	kind: u8,
	key: *const u8,
	key_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if key_len > 0 && key.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| *kind != TimerKind::ForgetPass) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `key` whenever `key_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut) and
	// a `key` valid for reads of `key_len` bytes, which the zero-length arm never touches.
	unsafe {
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let key = if key_len == 0 {
			EncodedKey::new(Vec::new())
		} else {
			EncodedKey::new(from_raw_parts(key, key_len))
		};
		match host.arm_timer(DateTime::from_order(due_bits), kind, &key) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_rearm_timers(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	kind: u8,
	moves: *const ExternCTimerMove,
	moves_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if moves_len > 0 && moves.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| !kind.is_unique()) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `moves` whenever `moves_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut), `moves`
	// valid and aligned for `moves_len` reads, and each key valid for reads of its `len` bytes, which a
	// zero-length key never touches and a null pointer with a non-zero length is refused before reading.
	unsafe {
		let wire = if moves_len == 0 {
			&[][..]
		} else {
			from_raw_parts(moves, moves_len)
		};
		let mut timers = Vec::with_capacity(wire.len());
		for timer in wire {
			let key = if timer.key.len == 0 {
				EncodedKey::new(Vec::new())
			} else if timer.key.ptr.is_null() {
				return EXTERN_C_ERROR_NULL_PTR;
			} else {
				EncodedKey::new(from_raw_parts(timer.key.ptr, timer.key.len))
			};
			timers.push(TimerMove {
				key,
				before: (timer.before_present != 0).then(|| DateTime::from_order(timer.before)),
				after: (timer.after_present != 0).then(|| DateTime::from_order(timer.after)),
			});
		}
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.rearm_timers(kind, &timers) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_flow_watermark(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	bits_out: *mut u64,
	present_out: *mut u8,
) -> i32 {
	if ctx.is_null() || bits_out.is_null() || present_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: null-checked above; `ctx` must be the context this host handed to the guest for the
	// duration of the call, and the out pointers must be valid for writes.
	unsafe {
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.flow_watermark() {
			Ok(Some(flow_watermark)) => {
				*bits_out = flow_watermark.to_order();
				*present_out = 1;
				EXTERN_C_OK
			}
			Ok(None) => {
				*bits_out = 0;
				*present_out = 0;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_disarm_timer(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	due_bits: u64,
	kind: u8,
	key: *const u8,
	key_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if key_len > 0 && key.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| *kind != TimerKind::ForgetPass) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `key` whenever `key_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut) and
	// a `key` valid for reads of `key_len` bytes, which the zero-length arm never touches.
	unsafe {
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let key = if key_len == 0 {
			EncodedKey::new(Vec::new())
		} else {
			EncodedKey::new(from_raw_parts(key, key_len))
		};
		match host.disarm_timer(DateTime::from_order(due_bits), kind, &key) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}
