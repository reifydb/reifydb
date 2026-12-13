// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::hint::black_box;

use reifydb_benches::{BenchReport, env_list_usize, env_u64, latency_histogram};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{KEYSPACES, columns_width},
		state::{GroupStateKey, group::GroupId},
	},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_operator::{resident::Resident, types::OperatorWrite};

const OPERATOR: OperatorId = OperatorId(1);
const KEYSPACES_DEFAULT: [usize; 3] = [1, 8, 32];
const WRITES_DEFAULT: [usize; 3] = [1, 16, 128];
const BATCHES_DEFAULT: u64 = 200_000;
const ROW_BYTES: usize = 32;

fn key(keyspace: usize, row: usize) -> GroupStateKey {
	let spec = &KEYSPACES[keyspace];
	let group = GroupId::from_bytes([row as u8; GroupId::WIDTH]);
	GroupStateKey::new(group, spec.id, vec![0u8; columns_width(spec.suffix)])
}

fn keys(keyspaces: usize, writes: usize) -> Vec<GroupStateKey> {
	(0..writes.max(keyspaces)).map(|index| key(index % keyspaces, index / keyspaces)).collect()
}

fn seeded(keys: &[GroupStateKey]) -> Resident {
	let resident = Resident::new();
	let inserts: Vec<OperatorWrite> = keys
		.iter()
		.map(|key| OperatorWrite::Insert {
			operator: OPERATOR,
			key: key.clone(),
			post: EncodedPodRow::new(&[1; ROW_BYTES]),
		})
		.collect();
	resident.apply_batch_with_checkpoints(&inserts, &[], &[], None);
	assert_eq!(resident.resident_entries(), keys.len(), "every seeded key must hold its own row");
	resident
}

fn measure(report: &mut BenchReport, keyspaces: usize, writes: usize, batches: u64) {
	let keys = keys(keyspaces, writes);
	let resident = seeded(&keys);
	let batch: Vec<OperatorWrite> = keys
		.iter()
		.take(writes)
		.map(|key| OperatorWrite::Replace {
			operator: OPERATOR,
			key: key.clone(),
			post: EncodedPodRow::new(&[2; ROW_BYTES]),
		})
		.collect();
	let mut histogram = latency_histogram();
	let started = Clock::Real.instant();
	for _ in 0..batches {
		let applied = Clock::Real.instant();
		resident.apply_batch_with_checkpoints(black_box(&batch), &[], &[], None);
		histogram.record(applied.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(
		&format!("operator_write keyspaces={keyspaces} writes={writes}"),
		batches,
		started.elapsed(),
		&histogram,
	);
}

fn main() {
	let keyspaces = env_list_usize("KEYSPACES", &KEYSPACES_DEFAULT);
	let writes = env_list_usize("WRITES", &WRITES_DEFAULT);
	assert!(!keyspaces.is_empty() && !writes.is_empty(), "KEYSPACES and WRITES must each name a count");
	let batches = env_u64("BATCHES", BATCHES_DEFAULT);

	let mut report = BenchReport::new("operator_write");
	for &keyspaces in &keyspaces {
		assert!((1..=KEYSPACES.len()).contains(&keyspaces), "there are only {} keyspaces", KEYSPACES.len());
		for &writes in &writes {
			measure(&mut report, keyspaces, writes, batches);
		}
	}
	report.save();
}
