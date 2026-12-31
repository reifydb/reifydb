// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use reifydb_value::value::datetime::DateTime;

use super::*;

const ONE_HOUR_IN: EpochSeconds = EpochSeconds::new(3_600);
const TWO_HOURS_IN: EpochSeconds = EpochSeconds::new(7_200);

struct ScriptedFloors;

impl FloorSource for ScriptedFloors {
	fn query_done_until(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn lease_min(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn consumer_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn subscription_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}
}

fn resolver() -> FloorResolver {
	let epoch = VersionEpoch::new();
	epoch.backfill(ONE_HOUR_IN, 1_000);
	epoch.record(TWO_HOURS_IN, 5_000);
	FloorResolver::new(Arc::new(ScriptedFloors), epoch)
}

fn now() -> DateTime {
	TWO_HOURS_IN.to_datetime()
}

fn one_hour() -> Duration {
	Duration::from_hours(1).expect("one hour is representable")
}

#[test]
fn a_row_expiry_floor_is_the_oldest_instant_kept() {
	let oldest_kept =
		now().checked_sub(one_hour()).unwrap().checked_add(Duration::from_nanoseconds_const(1)).unwrap();

	assert_eq!(
		resolver().term(FloorTerm::RowExpiry, now(), Some(one_hour())),
		Some(Floor::Instant(oldest_kept)),
		"the row expiry floor must be the oldest instant a row may carry and still be kept"
	);
}

#[test]
fn a_clock_driven_term_is_exactly_one_that_resolves_to_an_instant() {
	let resolver = resolver();

	for term in FloorTerm::all() {
		let resolved = resolver.term(*term, now(), Some(one_hour()));
		match resolved {
			Some(Floor::Instant(_)) => assert!(
				term.is_clock_driven(),
				"{term} resolves to an instant off the clock but is not classified \
				 clock-driven, so a floor that cannot be pinned would still be alarmed on"
			),
			Some(Floor::Version(_)) => assert!(
				!term.is_clock_driven(),
				"{term} resolves to a version derived from another party's progress, so \
				 classifying it clock-driven disables the alarm that catches it wedged"
			),
			None => panic!("{term} resolved no floor; the fixture must place every term"),
		}
	}
}

struct RacingFloors {
	query: AtomicU64,
	lease: AtomicU64,
	raced: AtomicBool,
}

impl RacingFloors {
	fn new() -> Self {
		Self {
			query: AtomicU64::new(10),
			lease: AtomicU64::new(u64::MAX),
			raced: AtomicBool::new(false),
		}
	}

	fn race_once(&self) {
		if !self.raced.swap(true, Ordering::SeqCst) {
			self.lease.store(10, Ordering::SeqCst);
			self.query.store(20, Ordering::SeqCst);
		}
	}
}

impl FloorSource for RacingFloors {
	fn query_done_until(&self) -> CommitVersion {
		let read = CommitVersion(self.query.load(Ordering::SeqCst));
		self.race_once();
		read
	}

	fn lease_min(&self) -> CommitVersion {
		let read = CommitVersion(self.lease.load(Ordering::SeqCst));
		self.race_once();
		read
	}

	fn consumer_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn subscription_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}
}

#[test]
fn a_lease_taken_between_the_floor_reads_is_never_below_the_cutoff() {
	for class in [LifecycleClass::BufferHistoricalGc, LifecycleClass::PersistentFlush] {
		let resolver = FloorResolver::new(Arc::new(RacingFloors::new()), VersionEpoch::new());

		let cutoff = resolver.cutoff(class, now(), None);

		assert!(
			matches!(cutoff, Some(Floor::Version(version)) if version <= CommitVersion(10)),
			"{class} cut above the lease at 10 that a reader took between the floor reads: {cutoff:?}"
		);
	}
}
