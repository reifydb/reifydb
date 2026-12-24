// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod context;
pub mod dictionary;
mod marshal;
pub mod state;
pub mod state_iterator;

use reifydb_sdk::{
	common::extern_c::wire::callbacks::{builder::BuilderCallbacks, memory::MemoryCallbacks},
	flow::operator::extern_c::wire::callbacks::{OperatorCallbacks, state::StateCallbacks},
};

use crate::{callbacks::extern_c::builder, procedure::callbacks::extern_c::memory};

pub fn create_host_callbacks() -> OperatorCallbacks {
	OperatorCallbacks {
		memory: MemoryCallbacks {
			alloc: memory::host_alloc,
			free: memory::host_free,
		},
		state: StateCallbacks {
			get: state::host_state_get,
			set: state::host_state_set,
			remove: state::host_state_remove,
			range: state::range::host_state_range,
			sweep: state::range::host_state_sweep,
			take_scanned_cells: state::range::host_state_take_scanned_cells,
			iterator_next: state::range::host_state_iterator_next,
			iterator_free: state::range::host_state_iterator_free,
			batch_read: state::host_state_batch_read,
			batch_write: state::host_state_batch_write,
			get_or_create_row_numbers: state::row_number::host_get_or_create_row_numbers,
			get_or_create_row_numbers_for_groups:
				state::row_number::host_get_or_create_row_numbers_for_groups,
			get_row_numbers: state::row_number::host_get_row_numbers,
			remove_row_number: state::row_number::host_remove_row_number,
			remove_row_number_for_group: state::row_number::host_remove_row_number_for_group,
			mint_row_numbers: state::row_number::host_mint_row_numbers,
			get_row_numbers_for_groups: state::row_number::host_get_row_numbers_for_groups,
			set_row_numbers_for_groups: state::row_number::host_set_row_numbers_for_groups,
			arm_timer: state::timer::host_arm_timer,
			disarm_timer: state::timer::host_disarm_timer,
			rearm_timers: state::timer::host_rearm_timers,
			flow_watermark: state::timer::host_flow_watermark,
			forget_group_identities: state::row_number::host_forget_group_identities,
			operator_queue_push: state::operator_queue::host_operator_queue_push,
			operator_queue_pop: state::operator_queue::host_operator_queue_pop,
			operator_queue_first: state::operator_queue::host_operator_queue_first,
			operator_queue_peek: state::operator_queue::host_operator_queue_peek,
			operator_queue_remove: state::operator_queue::host_operator_queue_remove,
		},
		dictionary_get: dictionary::host_dictionary_get,
		dictionary_find: dictionary::host_dictionary_find,
		dictionary_intern: dictionary::host_dictionary_intern,
		builder: BuilderCallbacks {
			acquire: builder::host_builder_acquire,
			data_ptr: builder::host_builder_data_ptr,
			offsets_ptr: builder::host_builder_offsets_ptr,
			commit: builder::host_builder_commit,
			emit_diff: builder::host_builder_emit_diff,
		},
	}
}
