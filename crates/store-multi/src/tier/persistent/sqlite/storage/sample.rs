// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::store::EntryKind;
use reifydb_store::sqlite::sample::{ListReader, SampleDomain};

use crate::tier::persistent::sqlite::entry::{current_table_name, current_table_name_to_entry};

const REMOVED: u64 = u64::MAX;

pub(crate) struct MultiSample;

impl SampleDomain for MultiSample {
	const TABLE: &'static str = "multi_size_sample";

	type Key = EntryKind;

	type Entry = u64;

	fn bytes(size: &u64) -> u64 {
		*size
	}

	fn write_key(table: &EntryKind, list: &mut Vec<u8>) {
		let name = current_table_name(*table);
		list.extend_from_slice(&(name.len() as u32).to_le_bytes());
		list.extend_from_slice(name.as_bytes());
	}

	fn read_key(list: &mut ListReader<'_>) -> EntryKind {
		let length = list.read_u32() as usize;
		let name = str::from_utf8(list.read(length)).expect("a size sample list names its tables in utf-8");
		current_table_name_to_entry(name).expect("a size sample list only names current tables")
	}

	fn write_entry(size: Option<&u64>, list: &mut Vec<u8>) {
		list.extend_from_slice(&size.copied().unwrap_or(REMOVED).to_le_bytes());
	}

	fn read_entry(list: &mut ListReader<'_>) -> Option<u64> {
		let size = list.read_u64();
		(size != REMOVED).then_some(size)
	}
}
