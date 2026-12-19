// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{KeyspaceVisitor, dispatch},
			state::{OperatorStateKey, group::GroupId},
			traits::Keyspace,
		},
		typed::layout::{KeyLayout, KeyValue},
	},
	state::typed::SuffixBytes,
};
use reifydb_store::sqlite::sample::{ListReader, SampleChange, SampleDomain, Samples};
use reifydb_value::util::hash::xxh3_64;

use crate::types::{DropMarker, FlushBatch, StagedWrite};

const REMOVED: u64 = u64::MAX;

#[derive(PartialEq)]
pub(crate) struct StateEntry {
	operator: OperatorId,
	first_column: u64,
	size: u64,
}

pub(crate) struct OperatorSample;

impl SampleDomain for OperatorSample {
	const TABLE: &'static str = "state_size_sample";

	type Key = ();

	type Entry = StateEntry;

	fn bytes(entry: &StateEntry) -> u64 {
		entry.size
	}

	fn write_key(_key: &(), _list: &mut Vec<u8>) {}

	fn read_key(_list: &mut ListReader<'_>) {}

	fn write_entry(entry: Option<&StateEntry>, list: &mut Vec<u8>) {
		let Some(entry) = entry else {
			list.extend_from_slice(&REMOVED.to_le_bytes());
			return;
		};
		list.extend_from_slice(&entry.size.to_le_bytes());
		list.extend_from_slice(&entry.operator.0.to_le_bytes());
		list.extend_from_slice(&entry.first_column.to_le_bytes());
	}

	fn read_entry(list: &mut ListReader<'_>) -> Option<StateEntry> {
		let size = list.read_u64();
		(size != REMOVED).then(|| StateEntry {
			operator: OperatorId(list.read_u64()),
			first_column: list.read_u64(),
			size,
		})
	}
}

pub(crate) fn sample_changes(
	samples: &Samples<OperatorSample>,
	batch: &FlushBatch,
) -> HashMap<(), SampleChange<OperatorSample>> {
	let mut change = samples.change_of(&());
	if !batch.drops.is_empty() {
		let dropped: HashSet<OperatorId> =
			batch.drops.iter().map(|DropMarker::OperatorState(operator)| *operator).collect();
		samples.remove_where(&(), &mut change, |entry| dropped.contains(&entry.operator));
	}
	let mut address = Vec::new();
	for (operator, key, write) in &batch.writes {
		address.clear();
		address.extend_from_slice(&operator.0.to_be_bytes());
		address.extend_from_slice(key.as_slice());
		let Some(hash) = change.pick(&address) else {
			continue;
		};
		let entry = match write {
			StagedWrite::Set(row) => Some(StateEntry {
				operator: *operator,
				first_column: first_column(key.as_slice()),
				size: (key.as_slice().len() + row.as_slice().len()) as u64,
			}),
			StagedWrite::Remove => None,
		};
		change.record(hash, entry);
	}
	if !batch.forgotten.is_empty() {
		let forgotten: HashSet<(OperatorId, u64)> = batch
			.forgotten
			.iter()
			.map(|(operator, group)| (*operator, column_hash(&KeyValue::Blob24(*group.as_bytes()))))
			.collect();
		samples.remove_where(&(), &mut change, |entry| {
			forgotten.contains(&(entry.operator, entry.first_column))
		});
	}
	HashMap::from([((), change)])
}

fn first_column(key: &[u8]) -> u64 {
	let (group, keyspace, suffix) =
		OperatorStateKey::decode_inner(key).expect("a staged operator state key must decode as one");
	dispatch(
		keyspace,
		FirstColumn {
			group,
			suffix,
		},
	)
	.expect("a staged keyspace must be in the catalogue")
}

struct FirstColumn<'a> {
	group: GroupId,
	suffix: &'a [u8],
}

impl KeyspaceVisitor for FirstColumn<'_> {
	type Output = u64;

	fn visit<K: Keyspace>(self) -> u64 {
		let suffix = <K::Suffix as SuffixBytes>::from_suffix_bytes(self.suffix)
			.expect("an operator state suffix must decode as its own keyspace layout");
		K::join(self.group, suffix).key_values().first().map_or(0, |column| column_hash(column))
	}
}

fn column_hash(column: &KeyValue) -> u64 {
	match column {
		KeyValue::U8(value) => xxh3_64(&[*value]),
		KeyValue::U64(value) => xxh3_64(&value.to_be_bytes()),
		KeyValue::Blob16(value) => xxh3_64(value),
		KeyValue::Blob24(value) => xxh3_64(value),
		KeyValue::Bytes(value) => xxh3_64(value),
		KeyValue::Tail(_) => panic!("a tail key column never reaches a keyspace table"),
	}
	.0
}
