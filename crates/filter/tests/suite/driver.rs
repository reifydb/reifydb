// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_filter::{
	adaptive::AdaptiveKeyFilter,
	config::FilterConfig,
	driver::{DriverProgress, RebuildDriver},
	size::FilterSize,
	size_keys::SizeKeys,
	source::{FilterSlice, KeyFilterSource},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::error::ValueError;

#[derive(Debug)]
struct FixedSize(u64);

impl FilterSize for FixedSize {
	fn size_keys(&self) -> SizeKeys {
		SizeKeys::new(self.0)
	}

	fn live_keys(&self) -> Option<u64> {
		None
	}
}

#[derive(Default, Debug)]
struct SourceState {
	hashes: Vec<u64>,
	pos: usize,
	restarts: usize,
	slices: usize,
}

#[derive(Clone, Debug)]
struct FakeSource {
	state: Arc<Mutex<SourceState>>,
}

impl FakeSource {
	fn new(hashes: Vec<u64>) -> Self {
		// The driver owns one clone and the test keeps another, so the key set can be mutated
		// between steps to simulate deletions and concurrent writes against a live scan.
		Self {
			state: Arc::new(Mutex::new(SourceState {
				hashes,
				pos: 0,
				restarts: 0,
				slices: 0,
			})),
		}
	}

	fn set_keys(&self, hashes: Vec<u64>) {
		self.state.lock().hashes = hashes;
	}

	fn restarts(&self) -> usize {
		self.state.lock().restarts
	}

	fn slices(&self) -> usize {
		self.state.lock().slices
	}
}

impl KeyFilterSource for FakeSource {
	fn name(&self) -> &'static str {
		"fake"
	}

	fn restart(&mut self) {
		let mut state = self.state.lock();
		state.pos = 0;
		state.restarts += 1;
	}

	fn next_slice(&mut self, budget: usize) -> Result<FilterSlice, ValueError> {
		let mut state = self.state.lock();
		state.slices += 1;
		let end = (state.pos + budget).min(state.hashes.len());
		let hashes = state.hashes[state.pos..end].to_vec();
		state.pos = end;
		let exhausted = state.pos >= state.hashes.len();
		Ok(FilterSlice {
			hashes,
			exhausted,
		})
	}
}

fn key(i: u64) -> u64 {
	i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x0005_DEEC_E66D
}

fn keys(range: std::ops::Range<u64>) -> Vec<u64> {
	range.map(key).collect()
}

fn sized(keys: u64) -> Arc<dyn FilterSize> {
	Arc::new(FixedSize(keys))
}

fn never_triggering() -> FilterConfig {
	// The trigger is pushed out of reach so a test that observes a rebuild proves it came from the
	// disabled-filter branch and not from fill.
	FilterConfig {
		fill_trigger: 1.5,
		..FilterConfig::default()
	}
}

fn run_to_commit(driver: &mut RebuildDriver) -> Vec<DriverProgress> {
	// Drives one full cycle and records every step so a caller can assert the exact shape of the
	// sequence; the cap turns a driver that never commits into a failure instead of a hang.
	let mut seen = Vec::new();
	for _ in 0..10_000 {
		let progress = driver.step().unwrap();
		seen.push(progress);
		if progress == DriverProgress::Committed {
			return seen;
		}
	}
	panic!("driver never committed: {:?}", seen);
}

#[test]
fn disabled_filter_starts_a_rebuild_on_the_first_step() {
	// A filter with no active bloom answers "may contain everything", so it saves nothing until the
	// first swap. That initial build must not wait for the fill trigger, which can never fire on a
	// filter that has never been built.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(keys(0..10));

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source), sized(1024), never_triggering());

	assert!(!filter.is_enabled());
	assert_eq!(driver.step().unwrap(), DriverProgress::Started);
}

#[test]
fn a_full_cycle_is_started_then_scanning_then_exactly_one_committed() {
	// The step sequence is the contract the actor schedules against: Started once, Scanning while
	// work remains, and a single Committed that ends the cycle. A second Committed would mean the
	// handle survived the swap; a missing one would leave the rebuild in flight forever.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let live = keys(0..10);
	let source = FakeSource::new(live.clone());
	let config = FilterConfig {
		scan_budget: 3,
		..never_triggering()
	};

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source), sized(1024), config);
	let sequence = run_to_commit(&mut driver);

	assert_eq!(
		sequence,
		vec![
			DriverProgress::Started,
			DriverProgress::Scanning,
			DriverProgress::Scanning,
			DriverProgress::Scanning,
			DriverProgress::Committed,
		]
	);
	assert_eq!(sequence.iter().filter(|p| **p == DriverProgress::Committed).count(), 1);

	assert!(filter.is_enabled(), "a committed rebuild must leave the filter enabled");
	for hash in &live {
		assert!(filter.may_contain(*hash), "key {} the source held answered absent after the swap", hash);
	}
	assert!(!filter.metrics().rebuilding);
	assert_eq!(filter.metrics().rebuilds, 1);
}

#[test]
fn a_committed_cycle_is_followed_by_idle_when_no_trigger_fires() {
	// Without this the driver would restart a rebuild on the very next tick and scan the whole key
	// space continuously, which is the cost the interval exists to bound.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(keys(0..100));

	let mut driver =
		RebuildDriver::new(filter.clone(), Box::new(source.clone()), sized(1024), FilterConfig::default());
	run_to_commit(&mut driver);

	let slices_after_build = source.slices();
	let restarts_after_build = source.restarts();

	assert_eq!(driver.step().unwrap(), DriverProgress::Idle);
	assert_eq!(driver.step().unwrap(), DriverProgress::Idle);

	assert_eq!(source.slices(), slices_after_build, "an idle step fetched a slice");
	assert_eq!(source.restarts(), restarts_after_build, "an idle step restarted the source");
	assert_eq!(filter.metrics().rebuilds, 1);
}

#[test]
fn dual_write_is_live_before_the_first_slice_is_ever_fetched() {
	// The ordering invariant. Dual-write begins at begin_rebuild, so begin_rebuild must happen before
	// the scan reads anything: a key written after the cursor passed its place but before the
	// rebuild began would land in neither the scan output nor the new filter, and the swap would then
	// answer "definitely absent" for a row that exists. Asserting slices() == 0 alongside rebuilding
	// is what makes this fail if begin_rebuild is moved after the first next_slice.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(keys(0..1000));
	let config = FilterConfig {
		scan_budget: 1,
		..never_triggering()
	};

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source.clone()), sized(1024), config);

	assert_eq!(driver.step().unwrap(), DriverProgress::Started);
	assert!(filter.metrics().rebuilding, "dual-write was not live when Started was returned");
	assert_eq!(source.slices(), 0, "a slice was fetched in the step that started the rebuild");
	assert_eq!(source.restarts(), 1, "the source was not rewound before the scan");
}

#[test]
fn a_rebuild_frees_the_space_held_by_deleted_keys() {
	// The reason the whole driver exists: a bloom cannot delete, so removed keys stay as permanent
	// false positives. After a rebuild over the shrunken source the removed keys must overwhelmingly
	// answer absent. A handful can still collide into the live keys' bits, so the assertion is on the
	// fraction surviving rather than on any single key.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let all = keys(0..4000);
	let source = FakeSource::new(all.clone());
	let config = FilterConfig {
		scan_budget: 500,
		..FilterConfig::default()
	};

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source.clone()), sized(4000), config);
	run_to_commit(&mut driver);

	let live: Vec<u64> = all[..400].to_vec();
	let removed: Vec<u64> = all[400..].to_vec();
	for hash in &removed {
		assert!(filter.may_contain(*hash), "setup failed: {} was not in the filter to begin with", hash);
	}

	source.set_keys(live.clone());
	assert!(filter.metrics().fill_ratio > FilterConfig::default().fill_trigger, "setup failed to arm the trigger");
	assert_eq!(driver.step().unwrap(), DriverProgress::Started);
	run_to_commit(&mut driver);

	for hash in &live {
		assert!(filter.may_contain(*hash), "live key {} was lost by the space-freeing rebuild", hash);
	}
	let still_present = removed.iter().filter(|hash| filter.may_contain(**hash)).count();
	let fraction = still_present as f64 / removed.len() as f64;
	assert!(fraction < 0.05, "{} of {} deleted keys still report present", still_present, removed.len());
}

#[test]
fn a_key_written_mid_rebuild_survives_the_swap() {
	// Dual-write end to end through the driver: a writer that adds a key after Started but before
	// Committed is exactly the race the ordering invariant protects. The control filter runs the same
	// cycle without the mid-rebuild write, proving the key is not simply a bloom false positive.
	let written = key(999_999);

	let control_filter = Arc::new(AdaptiveKeyFilter::new());
	let mut control = RebuildDriver::new(
		control_filter.clone(),
		Box::new(FakeSource::new(keys(0..4000))),
		sized(4000),
		FilterConfig {
			scan_budget: 500,
			..FilterConfig::default()
		},
	);
	run_to_commit(&mut control);
	assert!(!control_filter.may_contain(written), "control key collides; pick another and retest");

	let filter = Arc::new(AdaptiveKeyFilter::new());
	let mut driver = RebuildDriver::new(
		filter.clone(),
		Box::new(FakeSource::new(keys(0..4000))),
		sized(4000),
		FilterConfig {
			scan_budget: 500,
			..FilterConfig::default()
		},
	);

	assert_eq!(driver.step().unwrap(), DriverProgress::Started);
	filter.add_many(&[written]);
	assert_eq!(driver.step().unwrap(), DriverProgress::Scanning);
	filter.add_many(&[written]);
	run_to_commit(&mut driver);

	assert!(filter.may_contain(written), "a key written during the rebuild was lost by the swap");
}

#[test]
fn fill_trigger_fires_on_a_saturated_filter() {
	// An undersized filter saturates and its false-positive rate goes to one, so fill has to catch it.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(keys(0..4000));
	let config = FilterConfig {
		scan_budget: 1000,
		fill_trigger: 0.4,
		..FilterConfig::default()
	};

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source.clone()), sized(200), config);
	run_to_commit(&mut driver);

	let metrics = filter.metrics();
	assert!(metrics.fill_ratio > config.fill_trigger, "setup failed to saturate: {}", metrics.fill_ratio);
	assert_eq!(driver.step().unwrap(), DriverProgress::Started);
}

#[test]
fn a_healthy_filter_stays_idle_without_touching_the_source() {
	// A rebuild is a full scan of the key space. Starting one when the trigger does not fire would turn a
	// bounded maintenance cost into a continuous one, so an idle decision must cost no scan at all.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(keys(0..100));

	let mut driver =
		RebuildDriver::new(filter.clone(), Box::new(source.clone()), sized(1024), FilterConfig::default());
	run_to_commit(&mut driver);

	let metrics = filter.metrics();
	assert!(metrics.fill_ratio <= FilterConfig::default().fill_trigger);

	let slices = source.slices();
	let restarts = source.restarts();
	for _ in 0..5 {
		assert_eq!(driver.step().unwrap(), DriverProgress::Idle);
	}
	assert_eq!(source.slices(), slices, "an idle decision fetched a slice");
	assert_eq!(source.restarts(), restarts, "an idle decision restarted the source");
}

#[test]
fn an_empty_source_still_produces_a_usable_filter() {
	// A source with no keys must still get a filter of the configured size that rules every key out.
	let filter = Arc::new(AdaptiveKeyFilter::new());
	let source = FakeSource::new(Vec::new());
	let config = never_triggering();

	let mut driver = RebuildDriver::new(filter.clone(), Box::new(source), sized(1024), config);
	assert_eq!(run_to_commit(&mut driver), vec![DriverProgress::Started, DriverProgress::Committed]);

	assert!(filter.is_enabled());
	let size_bits = filter.metrics().size_bits;
	assert_eq!(size_bits, 10_240, "an empty source did not get the configured size");
	assert!(!filter.may_contain(key(7)), "a filter built from an empty source must rule everything out");
}
