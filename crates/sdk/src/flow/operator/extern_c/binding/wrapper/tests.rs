// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::metrics::heap::StateMemory;
use reifydb_value::{byte_size::ByteSize, count::Count};

use super::*;

fn memory(entries: u64, bytes: u64) -> StateMemory {
	StateMemory::new(Count::new(entries), ByteSize::from_bytes(bytes))
}

#[test]
fn guest_usage_carries_the_row_number_cache_on_its_own_fields() {
	let sample = OperatorSample::with_memory(memory(10, 4096)).with_row_number_cache(memory(2, 512));

	let usage = usage_from_sample(Some(sample));

	assert_eq!(usage.state_bytes, 4096);
	assert_eq!(usage.state_entries, 10);
	assert_eq!(usage.row_number_bytes, 512);
	assert_eq!(usage.row_number_entries, 2);
}

#[test]
fn an_operator_reporting_nothing_yields_a_zeroed_usage() {
	let usage = usage_from_sample(None);

	assert_eq!(usage.state_bytes, 0);
	assert_eq!(usage.state_entries, 0);
	assert_eq!(usage.row_number_bytes, 0);
	assert_eq!(usage.row_number_entries, 0);
}
