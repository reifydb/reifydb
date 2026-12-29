// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(dead_code)]
mod transport;

use std::{
	collections::{HashMap, HashSet},
	fmt::{self, Display, Formatter},
	sync::{
		Arc, Barrier,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	thread,
};

use hdrhistogram::Histogram;
use reifydb::{Database, embedded, engine::engine::StandardEngine, server};
use reifydb_allocator::set_global_allocator;
use reifydb_benches::{BenchReport, env_list_usize, env_opt, env_u64, latency_histogram, median_by_throughput, merge};
use reifydb_client::WireFormat;
use reifydb_codec::result_set::ResultSet;
use reifydb_runtime::context::clock::{Clock, Instant};
use reifydb_testing::scenario::query::OperationKind;
use reifydb_value::value::{Value, duration::Duration as ValueDuration};
use rustls::crypto::ring::default_provider;

use crate::transport::{
	ALL_TRANSPORTS, Driver, GRPC_PORT_DEFAULT, HTTP_PORT_DEFAULT, Identity, Transport, WS_PORT_DEFAULT,
};

const WORKERS_DEFAULT: [usize; 4] = [1, 4, 16, 32];
const PARTITIONS_DEFAULT: [usize; 3] = [1, 16, 128];
const BATCH_DEFAULT: u64 = 10;
const DEPTH_DEFAULT: u64 = 10_000;
const RATE_DEFAULT: u64 = 20_000;
const SECONDS_DEFAULT: u64 = 3;
const KEYS_DEFAULT: u64 = 0;
const LEASE_SECONDS_DEFAULT: u64 = 30;
const REPEATS_DEFAULT: u64 = 5;
const BUDGET_SECONDS_DEFAULT: u64 = 30;
const WAIT_MILLIS_DEFAULT: u64 = 1_000;
const INSERT_BATCH: u64 = 50;
const ALL_MODES: [Mode; 2] = [Mode::Drain, Mode::Steady];
const ALL_CLAIMS: [Claim; 2] = [Claim::Poll, Claim::LongPoll];

set_global_allocator!();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
	Drain,
	Steady,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claim {
	Poll,
	LongPoll,
}

impl Claim {
	fn label(self) -> &'static str {
		match self {
			Claim::Poll => "poll",
			Claim::LongPoll => "longpoll",
		}
	}

	fn parse(raw: &str) -> Option<Self> {
		ALL_CLAIMS.into_iter().find(|claim| claim.label() == raw.trim())
	}
}

impl Display for Claim {
	fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), fmt::Error> {
		f.write_str(self.label())
	}
}

impl Mode {
	fn label(self) -> &'static str {
		match self {
			Mode::Drain => "drain",
			Mode::Steady => "steady",
		}
	}

	fn parse(raw: &str) -> Option<Self> {
		ALL_MODES.into_iter().find(|mode| mode.label() == raw.trim())
	}
}

impl Display for Mode {
	fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), fmt::Error> {
		f.write_str(self.label())
	}
}

#[derive(Debug, Clone, Copy)]
struct Cell {
	mode: Mode,
	transport: Transport,
	claim: Claim,
	workers: usize,
	partitions: usize,
}

struct Knobs {
	batch: u64,
	depth: u64,
	rate: u64,
	seconds: u64,
	keys: u64,
	lease_seconds: u64,
	wait_millis: u64,
	budget: ValueDuration,
	format: WireFormat,
}

struct Claimed {
	seq: u64,
	key: String,
	at: ValueDuration,
}

struct ClaimedRow {
	token: String,
	seq: u64,
	key: String,
}

struct Outcome {
	claim_latency: Histogram<u64>,
	delay: Histogram<u64>,
	e2e: Histogram<u64>,
	claimed: Vec<Claimed>,
	acked: u64,
	claim_calls: u64,
	empty_claims: u64,
	last_ack: Option<Instant>,
}

impl Outcome {
	fn new() -> Self {
		Self {
			claim_latency: latency_histogram(),
			delay: latency_histogram(),
			e2e: latency_histogram(),
			claimed: Vec::new(),
			acked: 0,
			claim_calls: 0,
			empty_claims: 0,
			last_ack: None,
		}
	}
}

struct Sample {
	acked: u64,
	claim_calls: u64,
	empty_claims: u64,
	enqueued: u64,
	elapsed: ValueDuration,
	claim_latency: Histogram<u64>,
	delay: Histogram<u64>,
	e2e: Histogram<u64>,
}

struct Shared<'a> {
	queue: &'a str,
	knobs: &'a Knobs,
	partitions: usize,
	claim: Claim,
	origin: Instant,
	enqueued_at: &'a [AtomicU64],
	producing: &'a AtomicBool,
	produced: &'a AtomicU64,
	acked: &'a AtomicU64,
}

fn transports() -> Vec<Transport> {
	match env_opt("TRANSPORTS") {
		Some(raw) => raw.split(',').filter_map(Transport::parse).collect(),
		None => ALL_TRANSPORTS.to_vec(),
	}
}

fn modes() -> Vec<Mode> {
	match env_opt("MODES") {
		Some(raw) => raw.split(',').filter_map(Mode::parse).collect(),
		None => ALL_MODES.to_vec(),
	}
}

fn claims() -> Vec<Claim> {
	match env_opt("CLAIM") {
		Some(raw) => raw.split(',').filter_map(Claim::parse).collect(),
		None => ALL_CLAIMS.to_vec(),
	}
}

fn wire_format() -> WireFormat {
	match env_opt("WIRE_FORMAT").as_deref() {
		Some("results") => WireFormat::Results,
		_ => WireFormat::Rbcf,
	}
}

fn build_database(serve: bool) -> Database {
	if !serve {
		return embedded::memory().build().expect("embedded database builds");
	}

	server::memory()
		.with_http(|http| http.bind_addr(format!("127.0.0.1:{}", HTTP_PORT_DEFAULT)))
		.with_ws(|ws| ws.bind_addr(format!("127.0.0.1:{}", WS_PORT_DEFAULT)))
		.with_grpc(|grpc| grpc.bind_addr(format!("127.0.0.1:{}", GRPC_PORT_DEFAULT)))
		.build()
		.expect("server database builds")
}

fn mint_token(db: &Database, serve: bool) -> Option<String> {
	if !serve {
		return None;
	}

	let token = "bench-queue-root".to_string();
	db.auth_service()
		.create_token(&token, Identity::Root.id(), None)
		.unwrap_or_else(|e| panic!("root token mints: {}", e));
	Some(token)
}

fn create_queue_rql(queue: &str, partitions: usize, keys: u64) -> String {
	let (shard_column, shard_option) = match partitions {
		0 | 1 => ("", ""),
		_ => (", shard: int64", "partition: { by: { shard } }, "),
	};
	if keys == 0 {
		format!("CREATE QUEUE {queue} {{ seq: int64{shard_column} }} WITH {{ {shard_option}fifo: {{}} }}")
	} else {
		format!(
			"CREATE QUEUE {queue} {{ seq: int64, tenant: utf8{shard_column} }} WITH {{ {shard_option}fifo: {{ ordered_by: tenant }} }}"
		)
	}
}

fn insert_rql(queue: &str, from: u64, count: u64, keys: u64, partitions: usize) -> String {
	let rows: Vec<String> = (from..from + count)
		.map(|seq| {
			let spread = if keys == 0 {
				seq
			} else {
				seq % keys
			};
			let shard = match partitions {
				0 | 1 => String::new(),
				_ => format!(", shard: {}", spread % partitions as u64),
			};
			if keys == 0 {
				format!("{{ seq: {seq}{shard} }}")
			} else {
				format!("{{ seq: {seq}, tenant: \"k{}\"{shard} }}", seq % keys)
			}
		})
		.collect();
	format!("INSERT {queue} [{}]", rows.join(", "))
}

fn parse_claim(result_sets: &[ResultSet], keyed: bool) -> Vec<ClaimedRow> {
	let mut rows = Vec::new();

	for result_set in result_sets {
		for row in result_set.to_rows() {
			let mut token = None;
			let mut seq = None;
			let mut key = None;

			for (name, value) in row {
				match (name.as_str(), value) {
					("token", Value::Utf8(value)) => token = Some(value),
					("seq", Value::Int64(value)) => seq = Some(value as u64),
					("tenant", Value::Utf8(value)) => key = Some(value),
					_ => {}
				}
			}

			let token = token.expect("claim returns a token column");
			let seq = seq.expect("claim returns the seq payload column with a readable value");
			let key = match keyed {
				true => key.expect("claim returns the tenant payload column with a readable value"),
				false => String::new(),
			};

			rows.push(ClaimedRow {
				token,
				seq,
				key,
			});
		}
	}

	rows
}

fn wait_within(wait: ValueDuration, remaining: ValueDuration) -> ValueDuration {
	match wait.to_std() <= remaining.to_std() {
		true => wait,
		false => ValueDuration::from_milliseconds(remaining.to_std().as_millis() as i64)
			.expect("a clamped wait is a representable duration"),
	}
}

fn work(driver: &Driver, name: &str, shared: &Shared<'_>, budget: ValueDuration) -> Outcome {
	let mut outcome = Outcome::new();
	let keyed = shared.knobs.keys > 0;
	let lease_ttl = ValueDuration::from_seconds(shared.knobs.lease_seconds as i64)
		.expect("LEASE_SECONDS is a representable duration");
	let parked = match shared.claim {
		Claim::Poll => ValueDuration::zero(),
		Claim::LongPoll => ValueDuration::from_milliseconds(shared.knobs.wait_millis as i64)
			.expect("WAIT_MILLIS is a representable duration"),
	};
	let deadline = Clock::Real.instant() + budget;

	loop {
		if Clock::Real.instant() >= deadline {
			break;
		}

		let stopped = !shared.producing.load(Ordering::Acquire);
		if stopped && shared.acked.load(Ordering::Acquire) >= shared.produced.load(Ordering::Acquire) {
			break;
		}

		let wait_for = match stopped {
			true => ValueDuration::zero(),
			false => wait_within(parked, deadline.duration_since(&Clock::Real.instant()).into()),
		};

		let call = Clock::Real.instant();
		let result_sets =
			driver.claim_result_sets(shared.queue, name, shared.knobs.batch as u32, lease_ttl, wait_for);
		let latency = call.elapsed();
		outcome.claim_calls += 1;

		let rows = parse_claim(&result_sets, keyed);
		if rows.is_empty() {
			outcome.empty_claims += 1;
			thread::yield_now();
			continue;
		}

		outcome.claim_latency.record(latency.as_nanos().max(1) as u64).ok();

		let claimed_at = shared.origin.elapsed();
		for row in &rows {
			let enqueued = shared.enqueued_at[row.seq as usize].load(Ordering::Acquire);
			if enqueued > 0 {
				let delay = (claimed_at.as_nanos() as u64).saturating_sub(enqueued);
				outcome.delay.record(delay.max(1)).ok();
			}
			outcome.claimed.push(Claimed {
				seq: row.seq,
				key: row.key.clone(),
				at: claimed_at.into(),
			});
		}

		for row in &rows {
			driver.command_result_sets(&format!(r#"CALL queue::ack("{}")"#, row.token));
			outcome.acked += 1;
			outcome.last_ack = Some(Clock::Real.instant());
			shared.acked.fetch_add(1, Ordering::Release);

			let enqueued = shared.enqueued_at[row.seq as usize].load(Ordering::Acquire);
			if enqueued > 0 {
				let e2e = (shared.origin.elapsed().as_nanos() as u64).saturating_sub(enqueued);
				outcome.e2e.record(e2e.max(1)).ok();
			}
		}
	}

	outcome
}

fn produce(driver: &Driver, shared: &Shared<'_>) {
	let capacity = shared.enqueued_at.len() as u64;
	let paced_from = Clock::Real.instant();
	let stop = paced_from.clone()
		+ ValueDuration::from_seconds(shared.knobs.seconds as i64)
			.expect("SECONDS is a representable duration");
	let mut seq = 0u64;

	while seq < capacity {
		let now = Clock::Real.instant();
		if now >= stop {
			break;
		}

		let target = paced_from.clone()
			+ ValueDuration::from_nanos_infallible(seq.saturating_mul(1_000_000_000) / shared.knobs.rate);
		if target > now {
			thread::sleep(&target - &now);
		}

		let count = INSERT_BATCH.min(capacity - seq);
		let stamp = (shared.origin.elapsed().as_nanos() as u64).max(1);
		for offset in 0..count {
			shared.enqueued_at[(seq + offset) as usize].store(stamp, Ordering::Release);
		}

		driver.command_result_sets(&insert_rql(shared.queue, seq, count, shared.knobs.keys, shared.partitions));
		seq += count;
	}

	shared.produced.store(seq, Ordering::Release);
	shared.producing.store(false, Ordering::Release);
}

fn verify(cell: Cell, knobs: &Knobs, outcomes: &[Outcome], acked: u64, enqueued: u64) {
	let cell_label = format!(
		"mode={} transport={} claim={} workers={} partitions={} keys={}",
		cell.mode, cell.transport, cell.claim, cell.workers, cell.partitions, knobs.keys
	);

	let mut seen = HashSet::new();
	let mut duplicates = Vec::new();
	for entry in outcomes.iter().flat_map(|outcome| outcome.claimed.iter()) {
		if !seen.insert(entry.seq) {
			duplicates.push(entry.seq);
		}
	}

	assert!(
		duplicates.is_empty(),
		"{cell_label}: {} items were handed to a second worker while a lease was live, first: {:?}",
		duplicates.len(),
		&duplicates[..duplicates.len().min(8)]
	);

	assert_eq!(
		acked,
		enqueued,
		"{cell_label}: acked {acked} of {enqueued} enqueued items, so items were lost or the {}s budget expired before the queue drained",
		knobs.budget.to_std().as_secs()
	);

	assert_eq!(
		seen.len() as u64,
		enqueued,
		"{cell_label}: claimed {} distinct items but {enqueued} were enqueued",
		seen.len()
	);

	if knobs.keys == 0 {
		return;
	}

	let mut by_key: HashMap<&str, Vec<&Claimed>> = HashMap::new();
	for entry in outcomes.iter().flat_map(|outcome| outcome.claimed.iter()) {
		by_key.entry(entry.key.as_str()).or_default().push(entry);
	}

	for (key, mut group) in by_key {
		group.sort_by_key(|entry| entry.at);
		for pair in group.windows(2) {
			assert!(
				pair[1].seq > pair[0].seq,
				"{cell_label}: key {key} was claimed out of order, item {} came after item {}",
				pair[1].seq,
				pair[0].seq
			);
		}
	}
}

fn run_once(engine: &StandardEngine, cell: Cell, knobs: &Knobs, token: Option<&str>, index: u64) -> Sample {
	let queue = format!("bench::jobs{index}");
	let setup = Driver::connect(Transport::Embedded, engine, knobs.format, Identity::Root, None);
	let _ = setup.execute(OperationKind::Admin, &create_queue_rql(&queue, cell.partitions, knobs.keys));

	let capacity = match cell.mode {
		Mode::Drain => knobs.depth,
		Mode::Steady => knobs.rate * knobs.seconds + INSERT_BATCH,
	};
	let enqueued_at: Vec<AtomicU64> = (0..capacity).map(|_| AtomicU64::new(0)).collect();

	if cell.mode == Mode::Drain {
		let mut seq = 0u64;
		while seq < knobs.depth {
			let count = INSERT_BATCH.min(knobs.depth - seq);
			setup.execute(
				OperationKind::Command,
				&insert_rql(&queue, seq, count, knobs.keys, cell.partitions),
			);
			seq += count;
		}
	}

	let steady = cell.mode == Mode::Steady;
	let producing = AtomicBool::new(steady);
	let produced = AtomicU64::new(knobs.depth);
	let acked_total = AtomicU64::new(0);
	let budget = match cell.mode {
		Mode::Drain => knobs.budget,
		Mode::Steady => ValueDuration::from_seconds(knobs.seconds as i64)
			.expect("SECONDS is a representable duration")
			.try_add(knobs.budget)
			.expect("SECONDS plus BUDGET_SECONDS is a representable duration"),
	};

	let shared = Shared {
		queue: &queue,
		knobs,
		partitions: cell.partitions,
		claim: cell.claim,
		origin: Clock::Real.instant(),
		enqueued_at: &enqueued_at,
		producing: &producing,
		produced: &produced,
		acked: &acked_total,
	};

	let ready = Arc::new(Barrier::new(cell.workers + usize::from(steady) + 1));
	let mut started = Clock::Real.instant();

	let outcomes: Vec<Outcome> = thread::scope(|scope| {
		let shared = &shared;

		if steady {
			let ready = Arc::clone(&ready);
			scope.spawn(move || {
				let driver =
					Driver::connect(cell.transport, engine, knobs.format, Identity::Root, token);
				ready.wait();
				produce(&driver, shared);
			});
		}

		let handles: Vec<_> = (0..cell.workers)
			.map(|worker| {
				let ready = Arc::clone(&ready);
				scope.spawn(move || {
					let driver = Driver::connect(
						cell.transport,
						engine,
						knobs.format,
						Identity::Root,
						token,
					);
					let name = format!("w{worker}");
					ready.wait();
					work(&driver, &name, shared, budget)
				})
			})
			.collect();

		ready.wait();
		started = Clock::Real.instant();

		handles.into_iter().map(|handle| handle.join().expect("worker thread does not panic")).collect()
	});

	let elapsed = outcomes
		.iter()
		.filter_map(|outcome| outcome.last_ack.clone())
		.max()
		.map(|at| at.duration_since(&started))
		.unwrap_or_else(|| started.elapsed())
		.into();
	let enqueued = produced.load(Ordering::Acquire);
	let acked = outcomes.iter().map(|outcome| outcome.acked).sum();

	verify(cell, knobs, &outcomes, acked, enqueued);
	let _ = setup.execute(OperationKind::Admin, &format!("DROP QUEUE {queue}"));

	let target = knobs.rate * knobs.seconds;
	if steady && enqueued * 10 < target * 9 {
		println!(
			"warning: producer enqueued {enqueued} of {target} items, so this cell measures the producer rather than the queue"
		);
	}

	Sample {
		acked,
		claim_calls: outcomes.iter().map(|outcome| outcome.claim_calls).sum(),
		empty_claims: outcomes.iter().map(|outcome| outcome.empty_claims).sum(),
		enqueued,
		elapsed,
		claim_latency: merge(outcomes.iter().map(|outcome| outcome.claim_latency.clone())),
		delay: merge(outcomes.iter().map(|outcome| outcome.delay.clone())),
		e2e: merge(outcomes.iter().map(|outcome| outcome.e2e.clone())),
	}
}

fn record(report: &mut BenchReport, label: &str, sample: &Sample, mode: Mode) {
	let jobs = match mode {
		Mode::Steady => &sample.e2e,
		Mode::Drain => &sample.claim_latency,
	};
	report.record(&format!("{label} section=jobs"), sample.acked, sample.elapsed.to_std(), jobs);
	report.record(
		&format!("{label} section=claim empty={} enqueued={}", sample.empty_claims, sample.enqueued),
		sample.claim_calls,
		sample.elapsed.to_std(),
		&sample.claim_latency,
	);

	if mode == Mode::Steady {
		report.record(&format!("{label} section=delay"), sample.acked, sample.elapsed.to_std(), &sample.delay);
	}
}

fn print_repro(cell: Cell, knobs: &Knobs) {
	println!(
		"repro= make bench-queue MODES={} TRANSPORTS={} CLAIM={} WORKERS={} PARTITIONS={} KEYS={}",
		cell.mode, cell.transport, cell.claim, cell.workers, cell.partitions, knobs.keys
	);
}

fn main() {
	let _ = default_provider().install_default();

	let transports = transports();
	let modes = modes();
	let claims = claims();
	let workers = env_list_usize("WORKERS", &WORKERS_DEFAULT);
	let partitions = env_list_usize("PARTITIONS", &PARTITIONS_DEFAULT);
	let repeats = env_u64("REPEATS", REPEATS_DEFAULT);

	let knobs = Knobs {
		batch: env_u64("BATCH", BATCH_DEFAULT),
		depth: env_u64("DEPTH", DEPTH_DEFAULT),
		rate: env_u64("RATE", RATE_DEFAULT),
		seconds: env_u64("SECONDS", SECONDS_DEFAULT),
		keys: env_u64("KEYS", KEYS_DEFAULT),
		lease_seconds: env_u64("LEASE_SECONDS", LEASE_SECONDS_DEFAULT),
		wait_millis: env_u64("WAIT_MILLIS", WAIT_MILLIS_DEFAULT),
		budget: ValueDuration::from_seconds(env_u64("BUDGET_SECONDS", BUDGET_SECONDS_DEFAULT) as i64)
			.expect("BUDGET_SECONDS is a representable duration"),
		format: wire_format(),
	};

	assert!(!transports.is_empty(), "TRANSPORTS matched no known transport");
	assert!(!modes.is_empty(), "MODES matched no known mode");
	assert!(!claims.is_empty(), "CLAIM matched no known claim strategy");
	assert!(!workers.is_empty(), "WORKERS matched no worker count");
	assert!(!partitions.is_empty(), "PARTITIONS matched no partition count");
	assert!(repeats > 0, "REPEATS must be at least one");
	assert!(knobs.batch > 0, "BATCH must be at least one");
	assert!(knobs.depth > 0, "DEPTH must be at least one");
	assert!(knobs.rate > 0, "RATE must be at least one");
	assert!(knobs.seconds > 0, "SECONDS must be at least one");
	assert!(knobs.lease_seconds > 0, "LEASE_SECONDS must be at least one");
	assert!(knobs.wait_millis > 0, "WAIT_MILLIS must be at least one");

	let serve = transports.iter().any(|transport| transport.is_wire());
	let db = build_database(serve);
	db.admin_as_root("CREATE NAMESPACE bench", ()).expect("bench namespace is creatable");
	let token = mint_token(&db, serve);
	let engine = db.engine();

	let measured: Vec<(Mode, Claim)> = modes
		.iter()
		.flat_map(|mode| claims.iter().map(move |claim| (*mode, *claim)))
		.filter(|(mode, claim)| *mode != Mode::Drain || *claim != Claim::LongPoll)
		.collect();

	if modes.contains(&Mode::Drain) && claims.contains(&Claim::LongPoll) {
		println!(
			"skipping mode=drain claim=longpoll: drain starts with no producer, so wait_for is zero on \
			 every call and the cell would repeat mode=drain claim=poll exactly"
		);
	}

	let cells = measured.len() * transports.len() * workers.len() * partitions.len();
	println!(
		"matrix cells={} modes={} claims={} transports={} workers={} partitions={} repeats={} keys={} batch={} wait_millis={}",
		cells,
		modes.len(),
		claims.len(),
		transports.len(),
		workers.len(),
		partitions.len(),
		repeats,
		knobs.keys,
		knobs.batch,
		knobs.wait_millis
	);

	let mut report = BenchReport::new("queue");
	let mut index = 0u64;

	for (mode, claim) in &measured {
		for transport in &transports {
			for count in &workers {
				for partition in &partitions {
					let cell = Cell {
						mode: *mode,
						transport: *transport,
						claim: *claim,
						workers: *count,
						partitions: *partition,
					};

					let mut samples = Vec::new();
					for _ in 0..repeats {
						index += 1;
						samples.push(run_once(engine, cell, &knobs, token.as_deref(), index));
					}

					let median = median_by_throughput(&samples, |sample| {
						(sample.acked, sample.elapsed.to_std())
					});
					let label = format!(
						"mode={} transport={} claim={} workers={} partitions={} keys={} batch={}",
						cell.mode,
						cell.transport,
						cell.claim,
						cell.workers,
						cell.partitions,
						knobs.keys,
						knobs.batch
					);
					record(&mut report, &label, median, *mode);
					print_repro(cell, &knobs);
				}
			}
		}
	}

	report.save();
}
