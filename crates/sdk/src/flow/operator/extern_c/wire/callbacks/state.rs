// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	common::extern_c::wire::{buffer::ExternCBuffer, key_ref::ExternCKeyRef},
	flow::operator::extern_c::wire::{
		context::ExternCContextRaw,
		iterators::ExternCStateIterator,
		state::{ExternCBatchSlot, ExternCGroupId, ExternCStateEntry, ExternCTimerMove},
	},
};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct StateCallbacks {
	pub set: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		rows: *const ExternCStateEntry,
		rows_len: usize,
	) -> i32,

	pub remove: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		keys: *const ExternCKeyRef,
		keys_len: usize,
	) -> i32,

	pub range: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		group: ExternCGroupId,
		keyspace: u8,
		start: *const u8,
		start_len: usize,
		start_bound_type: u8,
		end: *const u8,
		end_len: usize,
		end_bound_type: u8,
		limit: usize,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub sweep: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		groups_len: usize,
		limit: usize,
		keyspaces: u64,
		complete_out: *mut u8,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub take_scanned_cells: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups_out: *mut ExternCGroupId,
		groups_cap: usize,
		groups_len_out: *mut usize,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub iterator_next: extern "C" fn(
		iterator: *mut ExternCStateIterator,
		out: *mut ExternCStateEntry,
		cap: usize,
		out_len: *mut usize,
	) -> i32,

	pub iterator_free: extern "C" fn(iterator: *mut ExternCStateIterator),

	pub get: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		keys: *const ExternCKeyRef,
		keys_len: usize,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub batch_read: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		keys: *const ExternCKeyRef,
		keys_len: usize,
		rows_out: *mut ExternCBuffer,
		present_out: *mut u8,
	) -> i32,

	pub batch_write: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		slots: *const ExternCBatchSlot,
		slots_len: usize,
	) -> i32,

	pub get_or_create_row_numbers: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		group: ExternCGroupId,
		keys: *const ExternCKeyRef,
		keys_len: usize,
		row_numbers_out: *mut u64,
		is_new_out: *mut u8,
	) -> i32,

	pub get_or_create_row_numbers_for_groups: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		groups_len: usize,
		row_numbers_out: *mut u64,
		is_new_out: *mut u8,
	) -> i32,

	pub get_row_numbers: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		group: ExternCGroupId,
		keys: *const ExternCKeyRef,
		keys_len: usize,
		row_numbers_out: *mut u64,
		present_out: *mut u8,
	) -> i32,

	pub remove_row_number: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		group: ExternCGroupId,
		keys: *const ExternCKeyRef,
		keys_len: usize,
	) -> i32,

	pub remove_row_number_for_group: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		groups_len: usize,
	) -> i32,

	pub mint_row_numbers:
		extern "C" fn(operator_id: u64, ctx: *mut ExternCContextRaw, count: u64, first_out: *mut u64) -> i32,

	pub get_row_numbers_for_groups: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		groups_len: usize,
		row_numbers_out: *mut u64,
		present_out: *mut u8,
	) -> i32,

	pub set_row_numbers_for_groups: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		row_numbers: *const u64,
		len: usize,
	) -> i32,

	pub arm_timer: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		due_bits: u64,
		kind: u8,
		key: *const u8,
		key_len: usize,
	) -> i32,

	pub disarm_timer: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		due_bits: u64,
		kind: u8,
		key: *const u8,
		key_len: usize,
	) -> i32,

	pub rearm_timers: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		kind: u8,
		moves: *const ExternCTimerMove,
		moves_len: usize,
	) -> i32,

	pub flow_watermark: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		bits_out: *mut u64,
		present_out: *mut u8,
	) -> i32,

	pub forget_group_identities: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		groups: *const ExternCGroupId,
		groups_len: usize,
		limit: usize,
		removed_out: *mut usize,
		more_out: *mut u8,
	) -> i32,

	pub operator_queue_push: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		queue: u8,
		rows: *const ExternCStateEntry,
		rows_len: usize,
	) -> i32,

	pub operator_queue_pop: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		queue: u8,
		from: *const u8,
		from_len: usize,
		from_bound_type: u8,
		through: *const u8,
		through_len: usize,
		limit: usize,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub operator_queue_first: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		queue: u8,
		from: *const u8,
		from_len: usize,
		from_bound_type: u8,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub operator_queue_peek: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		queue: u8,
		from: *const u8,
		from_len: usize,
		from_bound_type: u8,
		limit: usize,
		iterator_out: *mut *mut ExternCStateIterator,
	) -> i32,

	pub operator_queue_remove: extern "C" fn(
		operator_id: u64,
		ctx: *mut ExternCContextRaw,
		queue: u8,
		keys: *const ExternCKeyRef,
		keys_len: usize,
	) -> i32,
}
