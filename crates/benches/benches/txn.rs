// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
	thread::JoinHandle,
};

use hdrhistogram::Histogram;
use reifydb_benches::{
	BenchReport, env_flag, env_list_usize, env_opt, env_select, env_u64, env_usize, latency_histogram,
	median_by_throughput, merge,
};
use reifydb_codec::{key as keycode, row::bytes::EncodedBytes};
use reifydb_core::{
	commit::queue::CommitQueue,
	event::{EventBus, transaction::PostCommitEvent},
	interface::store::{EntryKind, classify_key},
};
use reifydb_model::{
	common::CommitVersion,
	default::{commit::QUEUE_MEMORY_LIMIT, flow::LOOKUP_TRACKER_ENTRIES, wal::SEGMENT_BYTES},
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::row::RowKey,
	testing::ProfileConfig,
};
use reifydb_runtime::{
	actor::system::{ActorSystem, testing::TestingSystem},
	context::{clock::Clock, rng::Rng},
	version_epoch::VersionEpoch,
};
use reifydb_store_multi::MultiStore;
use reifydb_transaction_api::multi::transaction::MultiTransaction;
use reifydb_transaction_impl::{
	multi::transaction::new_multi_transaction,
	wal::{memory_wal, nop_wal, replay},
};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{duration::Duration, row_number::RowNumber},
};

const TXNS_PER_THREAD_DEFAULT: u64 = 50_000;
const REPEATS_DEFAULT: usize = 5;
const KEY_STRIDE: u64 = 1_000_000;
const STALL_THREAD_ID: u64 = 1_000;

#[derive(Clone, Copy, PartialEq)]
enum TableLayout {
	SharedTable,
	TablePerThread,
}

impl TableLayout {
	fn label(self) -> &'static str {
		match self {
			TableLayout::SharedTable => "shared_table",
			TableLayout::TablePerThread => "table_per_thread",
		}
	}

	fn storage_for(self, thread_id: u64) -> StorageId {
		match self {
			TableLayout::SharedTable => StorageId::table(TableId::persistent(1)),
			TableLayout::TablePerThread => StorageId::table(TableId::persistent(thread_id + 1)),
		}
	}
}

fn build_stack(wal_enabled: bool) -> (TestingSystem, MultiTransaction) {
	let actor_system = ActorSystem::testing(Clock::Real);
	let spawner = actor_system.spawner();
	let event_bus = EventBus::new(&spawner);
	event_bus.register::<PostCommitEvent, _>(CommitQueue::new(
		QUEUE_MEMORY_LIMIT,
		wal_enabled,
		CommitVersion(0),
		LOOKUP_TRACKER_ENTRIES as usize,
		Clock::Real,
	));
	let multi_store = MultiStore::testing_memory();
	let wal = if wal_enabled {
		memory_wal(Clock::Real)
	} else {
		nop_wal(SEGMENT_BYTES)
	}
	.expect("benchmark commit log must build");
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	let multi = new_multi_transaction(
		multi_store,
		event_bus,
		spawner,
		Clock::Real,
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(ProfileConfig),
		wal,
		recovery,
	)
	.expect("benchmark transaction stack must build");
	(actor_system, multi)
}

fn encoded_key(layout: TableLayout, thread_id: u64, index: u64) -> RowKey {
	RowKey {
		storage: layout.storage_for(thread_id),
		row: RowNumber(thread_id * KEY_STRIDE + index + 1),
	}
}

fn encoded_bytes(value: u64) -> EncodedBytes {
	EncodedBytes(CowVec::new(keycode::encode_u64(value).to_vec()))
}

struct Sample {
	ops: u64,
	elapsed: Duration,
	begin: Histogram<u64>,
	commit: Histogram<u64>,
	query_begin: Histogram<u64>,
	query_ops: u64,
}

fn spawn_stall_writer(multi: &MultiTransaction, stall_keys: u64, running: &Arc<AtomicBool>) -> JoinHandle<()> {
	let multi = multi.clone();
	let running = running.clone();
	thread::spawn(move || {
		let mut round = 0u64;
		while running.load(Ordering::Relaxed) {
			let mut txn = multi
				.begin_command(multi.generate_transaction_id())
				.expect("begin_command must succeed");
			for index in 0..stall_keys {
				txn.set(vec![(
					encoded_key(
						TableLayout::TablePerThread,
						STALL_THREAD_ID,
						round * stall_keys + index,
					)
					.into(),
					encoded_bytes(index),
				)])
				.expect("set must succeed");
			}
			txn.commit().expect("stall writer keys are disjoint from every other thread");
			round += 1;
		}
	})
}

fn spawn_readers(
	multi: &MultiTransaction,
	readers: usize,
	running: &Arc<AtomicBool>,
) -> Vec<JoinHandle<(Histogram<u64>, u64)>> {
	(0..readers)
		.map(|_| {
			let multi = multi.clone();
			let running = running.clone();
			thread::spawn(move || {
				let mut histogram = latency_histogram();
				let mut ops = 0u64;
				while running.load(Ordering::Relaxed) {
					let begin_start = Clock::Real.instant();
					let txn = multi
						.begin_query(multi.generate_transaction_id())
						.expect("begin_query must succeed");
					histogram
						.record(begin_start.elapsed().as_nanos() as u64)
						.expect("latency within bounds");
					drop(txn);
					ops += 1;
				}
				(histogram, ops)
			})
		})
		.collect()
}

fn run_once(
	threads: usize,
	layout: TableLayout,
	wal_enabled: bool,
	iterations: u64,
	readers: usize,
	stall_keys: u64,
) -> Sample {
	let (_actor_system, multi) = build_stack(wal_enabled);
	let total = iterations * threads as u64;

	let running = Arc::new(AtomicBool::new(true));
	let reader_handles = spawn_readers(&multi, readers, &running);
	let stall_handle = (stall_keys > 0).then(|| spawn_stall_writer(&multi, stall_keys, &running));

	let start = Clock::Real.instant();
	let mut handles = Vec::with_capacity(threads);
	for thread_id in 0..threads as u64 {
		let multi = multi.clone();
		handles.push(thread::spawn(move || {
			let mut begin_histogram = latency_histogram();
			let mut commit_histogram = latency_histogram();
			for index in 0..iterations {
				let begin_start = Clock::Real.instant();
				let mut txn = multi
					.begin_command(multi.generate_transaction_id())
					.expect("begin_command must succeed");
				begin_histogram
					.record(begin_start.elapsed().as_nanos() as u64)
					.expect("latency within bounds");
				txn.set(vec![(encoded_key(layout, thread_id, index).into(), encoded_bytes(index))])
					.expect("set must succeed");
				let commit_start = Clock::Real.instant();
				txn.commit().expect("disjoint keys must not conflict");
				commit_histogram
					.record(commit_start.elapsed().as_nanos() as u64)
					.expect("latency within bounds");
			}
			(begin_histogram, commit_histogram)
		}));
	}
	let (begin_histograms, commit_histograms): (Vec<_>, Vec<_>) =
		handles.into_iter().map(|handle| handle.join().expect("bench thread panicked")).unzip();
	let elapsed = start.elapsed().into();

	running.store(false, Ordering::Relaxed);
	if let Some(handle) = stall_handle {
		handle.join().expect("stall writer panicked");
	}
	let (query_histograms, query_ops): (Vec<_>, Vec<_>) =
		reader_handles.into_iter().map(|handle| handle.join().expect("reader thread panicked")).unzip();

	Sample {
		ops: total,
		elapsed,
		begin: merge(begin_histograms),
		commit: merge(commit_histograms),
		query_begin: merge(query_histograms),
		query_ops: query_ops.into_iter().sum(),
	}
}

#[allow(clippy::too_many_arguments)]
fn write_txns(
	report: &mut BenchReport,
	threads: usize,
	layout: TableLayout,
	wal_enabled: bool,
	iterations: u64,
	repeats: usize,
	readers: usize,
	stall_keys: u64,
) {
	let samples: Vec<Sample> =
		(0..repeats).map(|_| run_once(threads, layout, wal_enabled, iterations, readers, stall_keys)).collect();
	let median = median_by_throughput(&samples, |s| (s.ops, s.elapsed.to_std()));

	let label = if wal_enabled {
		layout.label().to_string()
	} else {
		format!("{} wal=nop", layout.label())
	};
	let wal = if wal_enabled {
		"log"
	} else {
		"nop"
	};
	report.record(
		&format!("txn_begin/{label} threads={threads}"),
		median.ops,
		median.elapsed.to_std(),
		&median.begin,
	);
	report.record(
		&format!("txn_commit/{label} threads={threads}"),
		median.ops,
		median.elapsed.to_std(),
		&median.commit,
	);
	if readers > 0 {
		report.record(
			&format!("txn_query_begin/{label} threads={threads} readers={readers} stall_keys={stall_keys}"),
			median.query_ops,
			median.elapsed.to_std(),
			&median.query_begin,
		);
	}
	println!(
		"repro= make bench-txn LAYOUTS={} WAL={wal} THREADS={threads} READERS={readers} STALL_KEYS={stall_keys}",
		layout.label()
	);
}

fn verify_key_classification() {
	let shared = classify_key(&encoded_key(TableLayout::SharedTable, 0, 0).encode());
	let other = classify_key(&encoded_key(TableLayout::SharedTable, 7, 0).encode());
	assert_eq!(shared, other, "shared_table must place every thread in one storage entry");
	assert_ne!(
		shared,
		EntryKind::Multi,
		"benchmark keys must decode as KeyCodec::Row, otherwise every thread contends on EntryKind::Multi"
	);

	let a = classify_key(&encoded_key(TableLayout::TablePerThread, 0, 0).encode());
	let b = classify_key(&encoded_key(TableLayout::TablePerThread, 1, 0).encode());
	assert_ne!(a, b, "table_per_thread must place each thread in its own storage entry");

	for layout in [TableLayout::SharedTable, TableLayout::TablePerThread] {
		let mut seen = HashSet::new();
		for thread_id in 0..32u64 {
			for index in [0u64, 1, KEY_STRIDE - 1] {
				let key = encoded_key(layout, thread_id, index).encode();
				assert!(
					seen.insert(key),
					"{} produced a duplicate key for thread {thread_id} index {index}; \
					 overlapping write sets would measure conflict handling, not throughput",
					layout.label()
				);
			}
		}
	}
}

fn main() {
	verify_key_classification();

	let matrix = env_flag("MATRIX");
	let explicit_threads = env_opt("THREADS").is_some();
	let iterations = env_u64("ITERATIONS", TXNS_PER_THREAD_DEFAULT);
	let repeats = env_usize("REPEATS", REPEATS_DEFAULT);

	assert!(
		iterations <= KEY_STRIDE,
		"ITERATIONS={iterations} exceeds the {KEY_STRIDE} row-number stride, so threads would write \
		 overlapping keys and the benchmark would measure conflict handling rather than throughput"
	);
	assert!(repeats > 0, "REPEATS must be at least one");

	let layouts_default: &[TableLayout] = if matrix || explicit_threads {
		&[TableLayout::SharedTable]
	} else {
		&[TableLayout::SharedTable, TableLayout::TablePerThread]
	};
	let layouts = env_select(
		"LAYOUTS",
		&[("shared_table", TableLayout::SharedTable), ("table_per_thread", TableLayout::TablePerThread)],
		layouts_default,
	);
	assert!(!layouts.is_empty(), "LAYOUTS matched no known table layout");

	let wals = env_select("WAL", &[("log", true), ("nop", false)], &[true]);
	assert!(!wals.is_empty(), "WAL matched no known commit log mode");

	let threads_default: &[usize] = if matrix {
		&[16, 24, 32]
	} else {
		&[1, 2, 4, 8, 12, 16, 24, 32]
	};
	let swept = env_list_usize("THREADS", threads_default);
	assert!(!swept.is_empty(), "THREADS matched no thread count");

	let readers = env_usize("READERS", 0);
	let stall_keys = env_u64("STALL_KEYS", 0);
	assert!(
		swept.iter().all(|threads| (*threads as u64) < STALL_THREAD_ID),
		"a writer thread id reached the stall writer's reserved id {STALL_THREAD_ID}, so the stall \
		 writer would share a table with a measured thread and the benchmark would report conflict \
		 handling rather than reader latency"
	);

	let mut report = BenchReport::new("txn");
	println!(
		"matrix cells={} layouts={} wals={} threads={} iterations={} repeats={}",
		layouts.len() * wals.len() * swept.len(),
		layouts.len(),
		wals.len(),
		swept.len(),
		iterations,
		repeats
	);

	for layout in &layouts {
		for wal_enabled in &wals {
			for threads in &swept {
				write_txns(
					&mut report,
					*threads,
					*layout,
					*wal_enabled,
					iterations,
					repeats,
					readers,
					stall_keys,
				);
			}
		}
	}
	report.save();
}
