// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::epoch::{BUCKET_WIDTH, EpochSeconds, EpochSpan};

use super::{EpochSampling, TTL_MIN, VersionEpoch, samples::Samples};

fn sec(seconds: u64) -> EpochSeconds {
	EpochSeconds::new(seconds)
}

fn small() -> VersionEpoch {
	VersionEpoch::with_sampling(EpochSampling {
		fine_samples: 5,
		coarse_bucket: EpochSpan::new(10),
		samples_max: Samples::new(50),
	})
}

fn record_sealed(epoch: &VersionEpoch, at: EpochSeconds, version: u64) {
	epoch.record(at, version);
	epoch.record(at.plus(BUCKET_WIDTH), version);
}

#[test]
fn cold_epoch_returns_none_so_gc_deletes_nothing() {
	let epoch = VersionEpoch::new();
	assert_eq!(
		epoch.version_at_or_before(sec(1_000)),
		None,
		"an empty epoch must yield no cutoff; otherwise a cold start would evict the whole store"
	);
}

#[test]
fn lookup_returns_latest_sample_at_or_before_target() {
	let epoch = VersionEpoch::new();
	epoch.record(sec(10), 10);
	epoch.record(sec(20), 20);
	epoch.record(sec(30), 30);

	assert_eq!(epoch.version_at_or_before(sec(5)), None, "target older than every sample -> no cutoff");
	assert_eq!(epoch.version_at_or_before(sec(15)), Some(10), "the lookup is the newest sample at or before");
	assert_eq!(epoch.version_at_or_before(sec(25)), Some(20), "the lookup advances with the target");
	assert_eq!(epoch.version_at_or_before(sec(9_999)), Some(30), "target after all samples -> newest");
}

#[test]
fn the_open_bucket_is_invisible_until_the_target_clears_it() {
	let epoch = VersionEpoch::new();
	epoch.record(sec(10), 42);

	assert_eq!(
		epoch.version_at_or_before(sec(10)),
		None,
		"an instant inside the open bucket must not resolve to that bucket's version"
	);
	assert_eq!(
		epoch.version_at_or_before(sec(10).plus(BUCKET_WIDTH)),
		Some(42),
		"once the target clears the bucket end every commit it holds is known to be older"
	);
}

#[test]
fn a_stale_timestamp_never_rewrites_a_newer_bucket() {
	let epoch = VersionEpoch::new();
	record_sealed(&epoch, sec(30), 30);
	epoch.record(sec(10), 5);

	assert_eq!(
		epoch.version_at_or_before(sec(40)),
		Some(30),
		"a backwards clock reading must be dropped, not applied"
	);
}

#[test]
fn record_keeps_highest_version_within_a_bucket() {
	let epoch = VersionEpoch::new();
	epoch.record(sec(10), 5);
	epoch.record(sec(10), 9);
	epoch.record(sec(10), 7);
	epoch.record(sec(20), 20);

	assert_eq!(
		epoch.version_at_or_before(sec(15)),
		Some(9),
		"the highest version committed in the bucket wins, and a lower one cannot undo it"
	);
}

#[test]
fn a_bucket_holds_one_sample_however_many_commits_land_in_it() {
	let epoch = VersionEpoch::new();
	for version in 1..=1_000u64 {
		epoch.record(sec(10), version);
	}
	epoch.record(sec(20), 1_001);

	assert_eq!(epoch.sample_count(), 1, "a thousand commits in one bucket must seal a single sample");
	assert_eq!(epoch.version_at_or_before(sec(15)), Some(1_000), "and it must carry the highest version");
}

#[test]
fn old_samples_survive_far_beyond_the_uniform_eviction_limit() {
	let epoch = small();
	for i in 1..=400u64 {
		epoch.record(sec(i), i);
	}

	assert!(epoch.sample_count() <= 50, "the map must stay inside its budget");
	assert!(epoch.version_at_or_before(sec(400)).is_some(), "precondition: the newest end resolves");
	assert!(
		epoch.version_at_or_before(sec(20)).is_some(),
		"a target 380 samples back must still resolve; uniform eviction would have dropped it"
	);
}

#[test]
fn thinning_never_reports_a_version_newer_than_the_exact_lookup() {
	let exact = VersionEpoch::with_sampling(EpochSampling {
		fine_samples: 5,
		coarse_bucket: EpochSpan::new(10),
		samples_max: Samples::new(10_000),
	});
	let thinned = small();
	for i in 1..=400u64 {
		exact.record(sec(i), i);
		thinned.record(sec(i), i);
	}

	for target in (1..=400u64).map(sec) {
		let truth = exact.version_at_or_before(target);
		if let Some(version) = thinned.version_at_or_before(target) {
			assert!(
				Some(version) <= truth,
				"thinned lookup {version:?} exceeded the exact lookup {truth:?} at {target:?}"
			);
		}
	}
}

#[test]
fn the_newest_samples_keep_full_resolution() {
	let epoch = small();
	for i in 1..=400u64 {
		epoch.record(sec(i), i);
	}

	assert_eq!(epoch.version_at_or_before(sec(400)), Some(399), "the newest sealed sample is exact");
	assert_eq!(epoch.version_at_or_before(sec(399)), Some(398), "one second back is still exact");
}

#[test]
fn a_narrowed_sampling_compacts_the_existing_map_immediately() {
	let epoch = VersionEpoch::with_sampling(EpochSampling {
		fine_samples: 5,
		coarse_bucket: EpochSpan::new(10),
		samples_max: Samples::new(10_000),
	});
	for i in 1..=400u64 {
		epoch.record(sec(i), i);
	}
	assert_eq!(epoch.sample_count(), 399, "precondition: nothing compacted under the wide rule");

	epoch.set_sampling(EpochSampling {
		fine_samples: 5,
		coarse_bucket: EpochSpan::new(10),
		samples_max: Samples::new(50),
	});

	assert!(epoch.sample_count() <= 50, "the narrowed budget must apply to samples already held");
	assert!(epoch.version_at_or_before(sec(400)).is_some(), "compaction must not empty the map");
}

#[test]
fn an_unresolved_lookup_is_counted() {
	let epoch = VersionEpoch::new();
	epoch.record(sec(100), 1);

	assert_eq!(epoch.stats().unresolved_lookups, 0, "a resolved lookup must not count");
	epoch.version_at_or_before(sec(50));
	epoch.version_at_or_before(sec(50));

	assert_eq!(epoch.stats().unresolved_lookups, 2, "every unanswerable lookup must be counted");
}

#[test]
fn coverage_reports_the_span_the_map_can_answer() {
	let epoch = VersionEpoch::new();
	assert_eq!(epoch.stats().coverage, EpochSpan::new(0), "an empty epoch covers nothing");

	epoch.record(sec(10), 1);
	epoch.record(sec(70), 2);

	assert_eq!(epoch.stats().coverage, EpochSpan::new(60), "coverage spans oldest sealed to open bucket");
	assert_eq!(epoch.stats().samples, 1, "only the rolled-over bucket is sealed; the newest is still open");
}

#[test]
fn guaranteed_coverage_exceeds_the_default_min_history_horizon() {
	let week = EpochSpan::new(7 * 24 * 60 * 60);

	assert!(
		EpochSampling::default().guaranteed_coverage() >= week,
		"default epoch coverage must reach the default MinHistoryHorizon"
	);
}

#[test]
fn the_minimum_ttl_covers_at_least_one_whole_bucket() {
	assert!(
		TTL_MIN.to_std().as_secs() >= BUCKET_WIDTH.seconds(),
		"a TTL at the minimum must span at least one whole bucket, or a row outlives its ttl by a \
		 multiple of itself"
	);
}
