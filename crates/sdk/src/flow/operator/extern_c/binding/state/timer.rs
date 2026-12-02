// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::state::timer::{TimerKind, TimerMove};
use reifydb_value::value::datetime::DateTime;

use crate::{
	common::extern_c::wire::{key_ref::ExternCKeyRef, status::EXTERN_C_OK},
	error::SdkError,
	flow::operator::extern_c::{binding::context::ExternCContext, wire::state::ExternCTimerMove},
};

pub(crate) fn arm_timer(
	ctx: &mut ExternCContext,
	due: DateTime,
	kind: TimerKind,
	key: &EncodedKey,
) -> Result<(), SdkError> {
	let bytes = key.as_bytes();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; bytes outlives the callback, which only reads it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.arm_timer)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			due.to_order(),
			kind as u8,
			bytes.as_ptr(),
			bytes.len(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_arm_timer failed with code {}", result)));
		}
	}

	Ok(())
}

pub(crate) fn rearm_timers(ctx: &mut ExternCContext, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
	if moves.is_empty() {
		return Ok(());
	}
	let wire: Vec<ExternCTimerMove> = moves
		.iter()
		.map(|timer| {
			let bytes = timer.key.as_bytes();
			ExternCTimerMove {
				key: ExternCKeyRef {
					ptr: bytes.as_ptr(),
					len: bytes.len(),
				},
				before: timer.before.map_or(0, |before| before.to_order()),
				before_present: u8::from(timer.before.is_some()),
				after: timer.after.map_or(0, |after| after.to_order()),
				after_present: u8::from(timer.after.is_some()),
			}
		})
		.collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; wire holds exactly moves.len() entries whose keys borrow moves, and both
	// outlive the callback, which only reads them.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.rearm_timers)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			kind as u8,
			wire.as_ptr(),
			wire.len(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_rearm_timers failed with code {}", result)));
		}
	}

	Ok(())
}

pub(crate) fn flow_watermark(ctx: &mut ExternCContext) -> Result<Option<DateTime>, SdkError> {
	let mut bits = 0u64;
	let mut present = 0u8;

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null, and the host keeps the ExternCContextRaw alive
	// and aligned for the whole guest call; bits and present are local stack slots.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.flow_watermark)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			&mut bits,
			&mut present,
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_flow_watermark failed with code {}", result)));
		}
	}

	Ok((present != 0).then(|| DateTime::from_order(bits)))
}

pub(crate) fn disarm_timer(
	ctx: &mut ExternCContext,
	due: DateTime,
	kind: TimerKind,
	key: &EncodedKey,
) -> Result<(), SdkError> {
	let bytes = key.as_bytes();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; bytes outlives the callback, which only reads it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.disarm_timer)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			due.to_order(),
			kind as u8,
			bytes.as_ptr(),
			bytes.len(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_disarm_timer failed with code {}", result)));
		}
	}

	Ok(())
}
