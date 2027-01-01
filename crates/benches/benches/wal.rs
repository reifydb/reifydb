// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fs,
	path::{Path, PathBuf},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
};

use reifydb_benches::{BenchReport, env_list_usize, env_u64, latency_histogram};
use reifydb_runtime::{
	context::clock::Clock,
	io::fs::{Fs, host::HostFs},
};
use reifydb_transaction_api::wal::WalConfigurator;
use reifydb_transaction_impl::wal::{CommitDevice, CommitWalImpl, open_wal};
use reifydb_value::byte_size::ByteSize;

const SEGMENT_MIB: u64 = 8;
const FILL_PAYLOAD_BYTES: usize = 5 * 1024 * 1024;
const PAYLOAD_BYTES: usize = 256;
const BENCH_KIND: u32 = 1;
const CLOSED_DEFAULT: [usize; 3] = [1, 10, 100];
const APPENDS_DEFAULT: u64 = 5_000;
const READS_DEFAULT: u64 = 2_000;

fn append(wal: &CommitWalImpl, payload: Vec<u8>) {
	wal.append_encoded(Clock::Real.now(), BENCH_KIND, payload).expect("bench append must succeed");
}

fn closed_segments(wal: &CommitWalImpl) -> usize {
	let CommitDevice::Log(log) = wal.device() else {
		panic!("the bench wal must write real segments");
	};
	log.bases(0).expect("bench log has one partition").len() - 1
}

fn build_wal(dir: &Path, closed: usize) -> CommitWalImpl {
	let config = WalConfigurator::new().segment_bytes(ByteSize::from_mib(SEGMENT_MIB)).configure();
	let wal = open_wal(Fs::Host(HostFs::new()), Clock::Real, dir, config).expect("bench wal must open");
	for _ in 0..=closed {
		append(&wal, vec![0; FILL_PAYLOAD_BYTES]);
	}
	wal.sync().expect("bench sync must succeed");
	assert_eq!(closed_segments(&wal), closed, "each fill record must close the segment before it");
	wal
}

fn measure_size_read(report: &mut BenchReport, wal: &CommitWalImpl, closed: usize, reads: u64) {
	let CommitDevice::Log(log) = wal.device() else {
		panic!("the bench wal must write real segments");
	};
	let mut histogram = latency_histogram();
	let started = Clock::Real.instant();
	for _ in 0..reads {
		let read = Clock::Real.instant();
		log.bytes(0).expect("bench size read must succeed");
		histogram.record(read.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(&format!("wal phase=size_read closed={closed}"), reads, started.elapsed(), &histogram);
}

fn measure_cursors(report: &mut BenchReport, wal: &CommitWalImpl, closed: usize, reads: u64) {
	let mut histogram = latency_histogram();
	let started = Clock::Real.instant();
	for _ in 0..reads {
		let read = Clock::Real.instant();
		wal.cursors().expect("bench cursors must be readable");
		histogram.record(read.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(&format!("wal phase=cursors closed={closed}"), reads, started.elapsed(), &histogram);
}

fn measure_append(report: &mut BenchReport, wal: &CommitWalImpl, phase: &str, closed: usize, appends: u64) {
	let mut histogram = latency_histogram();
	let started = Clock::Real.instant();
	for _ in 0..appends {
		let payload = vec![0; PAYLOAD_BYTES];
		let append_started = Clock::Real.instant();
		append(wal, payload);
		histogram.record(append_started.elapsed().as_nanos() as u64).expect("latency is within bounds");
	}
	report.record(&format!("wal phase={phase} closed={closed}"), appends, started.elapsed(), &histogram);
	let drain_started = Clock::Real.instant();
	wal.sync().expect("bench sync must succeed");
	report.record_throughput(&format!("wal phase={phase}_drain closed={closed}"), appends, drain_started.elapsed());
}

fn measure_append_with_cursors(report: &mut BenchReport, wal: &CommitWalImpl, closed: usize, appends: u64) {
	let running = Arc::new(AtomicBool::new(true));
	let reader = {
		let wal = wal.clone();
		let running = running.clone();
		thread::spawn(move || {
			while running.load(Ordering::Relaxed) {
				wal.cursors().expect("bench cursors must be readable");
			}
		})
	};
	measure_append(report, wal, "append_with_cursors", closed, appends);
	running.store(false, Ordering::Relaxed);
	reader.join().expect("bench cursor reader panicked");
}

fn main() {
	let closed_counts = env_list_usize("CLOSED", &CLOSED_DEFAULT);
	assert!(!closed_counts.is_empty(), "CLOSED matched no segment count");
	let appends = env_u64("APPENDS", APPENDS_DEFAULT);
	let reads = env_u64("READS", READS_DEFAULT);

	let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("bench-wal");
	if root.exists() {
		fs::remove_dir_all(&root).expect("stale bench wal directory is removable");
	}
	fs::create_dir_all(&root).expect("bench wal directory is creatable");

	let mut report = BenchReport::new("wal");
	for &closed in &closed_counts {
		let dir = root.join(format!("closed-{closed}"));
		let wal = build_wal(&dir, closed);
		measure_size_read(&mut report, &wal, closed, reads);
		measure_cursors(&mut report, &wal, closed, reads);
		measure_append(&mut report, &wal, "append", closed, appends);
		measure_append_with_cursors(&mut report, &wal, closed, appends);
		assert_eq!(closed_segments(&wal), closed, "a roll while measuring would mix two segment counts");
		drop(wal);
		fs::remove_dir_all(&dir).expect("bench wal directory is removable");
	}
	fs::remove_dir_all(&root).expect("bench wal root is removable");
	report.save();
}
