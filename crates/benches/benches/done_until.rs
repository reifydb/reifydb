// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc, LazyLock,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	thread,
};

use hdrhistogram::Histogram;
use reifydb_benches::{BenchReport, env_list_usize, env_opt, env_select, env_u64, latency_histogram, merge};
use reifydb_model::common::CommitVersion;
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};
use reifydb_transaction_impl::multi::done_until::done_until::DoneUntil;
use reifydb_value::value::duration::Duration as ValueDuration;

const ALL_PHASES: [(&str, Phase); 6] = [
	("pipeline", Phase::Pipeline),
	("pipeline_with_advancer", Phase::PipelineWithAdvancer),
	("burst", Phase::Burst),
	("burst_with_advancer", Phase::BurstWithAdvancer),
	("wait_fast_path", Phase::WaitFastPath),
	("mixed_poll", Phase::MixedPoll),
];

static PIPELINE_OPS: LazyLock<u64> = LazyLock::new(|| env_u64("PIPELINE_OPS", 1_000_000));
static BURST_OPS_PER_THREAD: LazyLock<u64> = LazyLock::new(|| env_u64("BURST_OPS", 5_000));
static WAIT_FAST_PATH_OPS: LazyLock<u64> = LazyLock::new(|| env_u64("WAIT_OPS", 1_000_000));

fn pipeline(report: &mut BenchReport, threads: usize) {
	let done_until = Arc::new(DoneUntil::new("bench-pipeline".into()));
	let counter = Arc::new(AtomicU64::new(0));

	let start = Clock::Real.instant();
	let mut handles = Vec::with_capacity(threads);
	for _ in 0..threads {
		let done_until = done_until.clone();
		let counter = counter.clone();
		handles.push(thread::spawn(move || {
			let mut histogram = latency_histogram();
			loop {
				let version = counter.fetch_add(1, Ordering::Relaxed) + 1;
				if version > *PIPELINE_OPS {
					break;
				}
				let op_start = Clock::Real.instant();
				done_until.register_in_flight(CommitVersion(version));
				done_until.mark_finished(CommitVersion(version));
				histogram.record(op_start.elapsed().as_nanos() as u64).expect("latency within bounds");
			}
			histogram
		}));
	}
	let histogram = merge(handles.into_iter().map(|handle| handle.join().expect("bench thread panicked")));
	let elapsed = start.elapsed();

	assert!(
		done_until
			.wait_for_mark_timeout(CommitVersion(*PIPELINE_OPS), ValueDuration::from_seconds(30).unwrap()),
		"pipeline benchmark lost a mark: done_until={:?} expected {}",
		done_until.done_until(),
		*PIPELINE_OPS
	);
	report.record(&format!("pipeline threads={threads}"), *PIPELINE_OPS, elapsed, &histogram);
}

fn burst(report: &mut BenchReport, threads: usize) {
	burst_against(report, threads, "burst", Arc::new(DoneUntil::new("bench-burst".into())));
}

fn burst_with_advancer(report: &mut BenchReport, threads: usize) {
	let system = ActorSystem::testing(Clock::Real);
	let done_until = Arc::new(DoneUntil::with_advancer("bench-burst-advancer".into(), &system.spawner()));
	burst_against(report, threads, "burst_advancer", done_until);
}

fn pipeline_with_advancer(report: &mut BenchReport, threads: usize) {
	let system = ActorSystem::testing(Clock::Real);
	let done_until = Arc::new(DoneUntil::with_advancer("bench-pipeline-advancer".into(), &system.spawner()));
	let counter = Arc::new(AtomicU64::new(0));

	let start = Clock::Real.instant();
	let mut handles = Vec::with_capacity(threads);
	for _ in 0..threads {
		let done_until = done_until.clone();
		let counter = counter.clone();
		handles.push(thread::spawn(move || {
			let mut histogram = latency_histogram();
			loop {
				let version = counter.fetch_add(1, Ordering::Relaxed) + 1;
				if version > *PIPELINE_OPS {
					break;
				}
				let op_start = Clock::Real.instant();
				done_until.register_in_flight(CommitVersion(version));
				done_until.mark_finished(CommitVersion(version));
				histogram.record(op_start.elapsed().as_nanos() as u64).expect("latency within bounds");
			}
			histogram
		}));
	}
	let histogram = merge(handles.into_iter().map(|handle| handle.join().expect("bench thread panicked")));
	let elapsed = start.elapsed();

	assert!(
		done_until
			.wait_for_mark_timeout(CommitVersion(*PIPELINE_OPS), ValueDuration::from_seconds(30).unwrap()),
		"pipeline_advancer benchmark lost a mark: done_until={:?} expected {}",
		done_until.done_until(),
		*PIPELINE_OPS
	);
	report.record(&format!("pipeline_advancer threads={threads}"), *PIPELINE_OPS, elapsed, &histogram);
}

fn burst_against(report: &mut BenchReport, threads: usize, label: &str, done_until: Arc<DoneUntil>) {
	let total = *BURST_OPS_PER_THREAD * threads as u64;

	let start = Clock::Real.instant();
	let mut handles = Vec::with_capacity(threads);
	for thread_id in 0..threads as u64 {
		let done_until = done_until.clone();
		handles.push(thread::spawn(move || {
			let mut histogram = latency_histogram();
			let first = thread_id * *BURST_OPS_PER_THREAD + 1;
			let last = (thread_id + 1) * *BURST_OPS_PER_THREAD;
			for version in first..=last {
				let op_start = Clock::Real.instant();
				done_until.register_in_flight(CommitVersion(version));
				done_until.mark_finished(CommitVersion(version));
				histogram.record(op_start.elapsed().as_nanos() as u64).expect("latency within bounds");
			}
			histogram
		}));
	}
	let histogram = merge(handles.into_iter().map(|handle| handle.join().expect("bench thread panicked")));
	let elapsed = start.elapsed();

	assert!(
		done_until.wait_for_mark_timeout(CommitVersion(total), ValueDuration::from_seconds(30).unwrap()),
		"burst benchmark lost a mark: done_until={:?} expected {total}",
		done_until.done_until()
	);
	report.record(&format!("{label} threads={threads}"), total, elapsed, &histogram);
}

fn wait_fast_path(report: &mut BenchReport) {
	let done_until = DoneUntil::new("bench-wait".into());
	for version in 1..=1_000 {
		done_until.register_in_flight(CommitVersion(version));
		done_until.mark_finished(CommitVersion(version));
	}

	let timeout = ValueDuration::from_seconds(1).unwrap();
	let mut histogram = latency_histogram();
	let start = Clock::Real.instant();
	for _ in 0..*WAIT_FAST_PATH_OPS {
		let op_start = Clock::Real.instant();
		let reached = done_until.wait_for_mark_timeout(CommitVersion(1_000), timeout);
		histogram.record(op_start.elapsed().as_nanos() as u64).expect("latency within bounds");
		assert!(reached, "fast path wait must succeed for an already reached mark");
	}
	let elapsed = start.elapsed();

	report.record("wait_fast_path threads=1", *WAIT_FAST_PATH_OPS, elapsed, &histogram);
}

fn mixed_poll(report: &mut BenchReport, worker_threads: usize) {
	let done_until = Arc::new(DoneUntil::new("bench-mixed".into()));
	let counter = Arc::new(AtomicU64::new(0));
	let stop = Arc::new(AtomicBool::new(false));

	let poller = {
		let done_until = done_until.clone();
		let stop = stop.clone();
		thread::spawn(move || {
			let mut polls: u64 = 0;
			while !stop.load(Ordering::Relaxed) {
				let _ = done_until.done_until();
				polls += 1;
			}
			polls
		})
	};

	let start = Clock::Real.instant();
	let mut handles = Vec::with_capacity(worker_threads);
	for _ in 0..worker_threads {
		let done_until = done_until.clone();
		let counter = counter.clone();
		handles.push(thread::spawn(move || {
			let mut histogram = latency_histogram();
			loop {
				let version = counter.fetch_add(1, Ordering::Relaxed) + 1;
				if version > *PIPELINE_OPS {
					break;
				}
				let op_start = Clock::Real.instant();
				done_until.register_in_flight(CommitVersion(version));
				done_until.mark_finished(CommitVersion(version));
				histogram.record(op_start.elapsed().as_nanos() as u64).expect("latency within bounds");
			}
			histogram
		}));
	}
	let histogram: Histogram<u64> =
		merge(handles.into_iter().map(|handle| handle.join().expect("bench thread panicked")));
	let elapsed = start.elapsed();
	stop.store(true, Ordering::Relaxed);
	let polls = poller.join().expect("poller thread panicked");

	report.record(&format!("mixed_poll workers={worker_threads}"), *PIPELINE_OPS, elapsed, &histogram);
	report.record_throughput(&format!("mixed_poll_reads workers={worker_threads}"), polls, elapsed);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
	Pipeline,
	PipelineWithAdvancer,
	Burst,
	BurstWithAdvancer,
	WaitFastPath,
	MixedPoll,
}

fn phase_label(phase: Phase) -> &'static str {
	ALL_PHASES.iter().find(|(_, candidate)| *candidate == phase).map(|(name, _)| *name).expect("phase is named")
}

fn main() {
	let phases = env_select("PHASES", &ALL_PHASES, &ALL_PHASES.map(|(_, phase)| phase));
	assert!(!phases.is_empty(), "PHASES matched no known phase");

	let override_threads = env_opt("THREADS").is_some();
	let threads_for = |default: &[usize]| env_list_usize("THREADS", default);

	let mut report = BenchReport::new("done_until");
	println!("phases={} threads_override={}", phases.len(), override_threads);

	for phase in &phases {
		let label = phase_label(*phase);
		match phase {
			Phase::Pipeline => {
				for threads in threads_for(&[1, 2, 4, 8, 16, 32]) {
					pipeline(&mut report, threads);
					println!("repro= make bench-done-until PHASES={label} THREADS={threads}");
				}
			}
			Phase::PipelineWithAdvancer => {
				for threads in threads_for(&[1, 8, 16]) {
					pipeline_with_advancer(&mut report, threads);
					println!("repro= make bench-done-until PHASES={label} THREADS={threads}");
				}
			}
			Phase::Burst => {
				for threads in threads_for(&[8, 16]) {
					burst(&mut report, threads);
					println!("repro= make bench-done-until PHASES={label} THREADS={threads}");
				}
			}
			Phase::BurstWithAdvancer => {
				for threads in threads_for(&[8, 16]) {
					burst_with_advancer(&mut report, threads);
					println!("repro= make bench-done-until PHASES={label} THREADS={threads}");
				}
			}
			Phase::WaitFastPath => {
				wait_fast_path(&mut report);
				println!("repro= make bench-done-until PHASES={label}");
			}
			Phase::MixedPoll => {
				for threads in threads_for(&[4]) {
					mixed_poll(&mut report, threads);
					println!("repro= make bench-done-until PHASES={label} THREADS={threads}");
				}
			}
		}
	}
	report.save();
}
