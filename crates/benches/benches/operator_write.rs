// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::hint::black_box;

use reifydb_benches::{BenchReport, env_list_usize, env_u64, latency_histogram};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{KEYSPACES, suffix_width_of},
		state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_api::operator::{store::OperatorStore, types::OperatorWrite};
use reifydb_store_operator::{config::MemoryOnlyConfig, store::memory_only_operator_store};

const OPERATOR: OperatorId = OperatorId(1);
const KEYSPACES_DEFAULT: [usize; 3] = [1, 8, 32];
const WRITES_DEFAULT: [usize; 3] = [1, 16, 128];
const BATCHES_DEFAULT: u64 = 200_000;
const ROW_BYTES: usize = 32;

fn fixed_width_keyspaces() -> Vec<(KeyspaceId, usize)> {
	KEYSPACES.iter().filter_map(|spec| suffix_width_of(spec.id).map(|width| (spec.id, width))).collect()
}

fn key(keyspace: usize, row: usize) -> GroupStateKey {
	let (id, width) = fixed_width_keyspaces()[keyspace];
	let group = GroupId::from_bytes([row as u8; GroupId::WIDTH]);
	GroupStateKey::new(group, id, vec![0u8; width])
}

fn keys(keyspaces: usize, writes: usize) -> Vec<GroupStateKey> {
	(0..writes.max(keyspaces)).map(|index| key(index % keyspaces, index / keyspaces)).collect()
}

fn inserts(keys: &[GroupStateKey]) -> Vec<OperatorWrite> {
	keys.iter()
		.map(|key| OperatorWrite::Insert {
			operator: OPERATOR,
			key: key.clone(),
			post: EncodedPodRow::new(&[1; ROW_BYTES]),
		})
		.collect()
}

fn held(store: &OperatorStore, keys: &[GroupStateKey]) -> usize {
	let probes: Vec<(OperatorId, GroupStateKey)> = keys.iter().map(|key| (OPERATOR, key.clone())).collect();
	store.state_exists(&probes).expect("a memory only probe answers").into_iter().filter(|held| *held).count()
}

fn apply(store: &OperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], None).expect("a memory only write lands");
}

fn seeded(keys: &[GroupStateKey]) -> OperatorStore {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	apply(&store, &inserts(keys));
	assert_eq!(held(&store, keys), keys.len(), "every seeded key must hold its own row");
	store
}

fn measure_replace(report: &mut BenchReport, keyspaces: usize, writes: usize, batches: u64) {
	let keys = keys(keyspaces, writes);
	let store = seeded(&keys);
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
		apply(&store, black_box(&batch));
		histogram.record(applied.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(
		&format!("operator_write phase=replace keyspaces={keyspaces} writes={writes}"),
		batches,
		started.elapsed(),
		&histogram,
	);
}

fn measure_churn(report: &mut BenchReport, keyspaces: usize, writes: usize, batches: u64) {
	let keys = keys(keyspaces, writes);
	let store = seeded(&keys);
	let removes: Vec<OperatorWrite> = keys
		.iter()
		.take(writes)
		.map(|key| OperatorWrite::Remove {
			operator: OPERATOR,
			key: key.clone(),
		})
		.collect();
	let inserts = inserts(&keys[..writes]);
	apply(&store, &removes);
	assert_eq!(held(&store, &keys), keys.len() - writes, "a remove that leaves its row measures no churn");
	apply(&store, &inserts);
	let mut histogram = latency_histogram();
	let started = Clock::Real.instant();
	for batch in 0..batches {
		let writes = match batch % 2 {
			0 => &removes,
			_ => &inserts,
		};
		let applied = Clock::Real.instant();
		apply(&store, black_box(writes));
		histogram.record(applied.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(
		&format!("operator_write phase=churn keyspaces={keyspaces} writes={writes}"),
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
	let fixed = fixed_width_keyspaces().len();
	for &keyspaces in &keyspaces {
		assert!((1..=fixed).contains(&keyspaces), "there are only {fixed} fixed-width keyspaces");
		for &writes in &writes {
			measure_replace(&mut report, keyspaces, writes, batches);
			measure_churn(&mut report, keyspaces, writes, batches);
		}
	}
	report.save();
}
