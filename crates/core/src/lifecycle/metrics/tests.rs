// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::datetime::DateTime;

use super::{LifecycleMetrics, STARVATION_WINDOW_NANOS, StuckOnset};
use crate::{
	common::CommitVersion,
	lifecycle::class::{Floor, FloorTerm, LifecycleClass},
};

const HOUR_NANOS: i64 = 3_600 * 1_000_000_000;

const BASE: i64 = 10 * HOUR_NANOS;

fn expiry_floor(nanos: i64) -> Option<(Floor, FloorTerm)> {
	Some((Floor::Instant(DateTime::from_nanos(nanos)), FloorTerm::RowExpiry))
}

#[test]
fn a_clock_driven_binding_is_never_reported_as_a_pinned_floor() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	for step in 0..20i64 {
		let instant_floor = match step % 2 {
			0 => BASE,
			_ => BASE - HOUR_NANOS,
		};
		let onset = metrics.record_reclamation(class, expiry_floor(instant_floor), 0, 2);

		assert!(
			!matches!(onset, StuckOnset::FloorPinned { .. }),
			"slice {step} reported a floor that nothing but the clock can move as pinned"
		);
	}
}

#[test]
fn a_catch_up_sweep_shorter_than_the_window_never_alarms() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;
	let step = STARVATION_WINDOW_NANOS as i64 / 100;

	for slice in 0..50i64 {
		let onset = metrics.record_reclamation(class, expiry_floor(BASE + slice * step), 0, 2);

		assert_eq!(onset, StuckOnset::Quiet, "slice {slice} alarmed inside the starvation window");
	}
}

#[test]
fn a_backlog_that_outlives_the_window_alarms_once_per_window() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	assert_eq!(metrics.record_reclamation(class, expiry_floor(BASE), 0, 7), StuckOnset::Quiet);
	assert_eq!(
		metrics.record_reclamation(class, expiry_floor(BASE + STARVATION_WINDOW_NANOS as i64), 0, 7),
		StuckOnset::Starved {
			binding: FloorTerm::RowExpiry,
			backlog_hint: 7,
		},
		"a backlog held across the whole window with nothing reclaimed must alarm"
	);
	assert_eq!(
		metrics.record_reclamation(class, expiry_floor(BASE + STARVATION_WINDOW_NANOS as i64 + 1), 0, 7),
		StuckOnset::Quiet,
		"the very next slice must not alarm again, or the window has bought nothing"
	);
}

#[test]
fn reclaiming_anything_restarts_the_starvation_window() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, expiry_floor(BASE), 0, 4);
	metrics.record_reclamation(class, expiry_floor(BASE + STARVATION_WINDOW_NANOS as i64), 12, 4);

	assert_eq!(
		metrics.record_reclamation(class, expiry_floor(BASE + STARVATION_WINDOW_NANOS as i64 + 1), 0, 4),
		StuckOnset::Quiet,
		"the slice after progress opens a fresh window rather than inheriting the old one"
	);
	assert_eq!(
		metrics.record_reclamation(class, expiry_floor(BASE + 2 * STARVATION_WINDOW_NANOS as i64), 0, 4),
		StuckOnset::Quiet,
		"and the fresh window must run its full length from the slice that opened it"
	);
	assert_eq!(
		metrics.record_reclamation(class, expiry_floor(BASE + 2 * STARVATION_WINDOW_NANOS as i64 + 2), 0, 4),
		StuckOnset::Starved {
			binding: FloorTerm::RowExpiry,
			backlog_hint: 4,
		},
		"once the fresh window elapses the class is starving again and must say so"
	);
}

#[test]
fn an_externally_pinned_floor_is_still_reported_as_pinned() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::BufferHistoricalGc;
	let floor = Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin));

	assert_eq!(metrics.record_reclamation(class, floor, 0, 3), StuckOnset::Quiet);

	assert_eq!(
		metrics.record_reclamation(class, floor, 0, 3),
		StuckOnset::FloorPinned {
			floor: Floor::Version(CommitVersion(10)),
			binding: FloorTerm::LeaseMin,
			backlog_hint: 3,
		},
		"a version floor that did not move while work waited must still name what holds it"
	);
}

#[test]
fn an_unresolvable_floor_alarms_only_when_something_is_waiting_on_it() {
	let idle = LifecycleMetrics::new();
	assert_eq!(
		idle.record_reclamation(LifecycleClass::RowTtl, None, 0, 0),
		StuckOnset::Quiet,
		"an unresolvable floor with nothing eligible is not a fault to alarm on"
	);

	let waiting = LifecycleMetrics::new();
	assert_eq!(
		waiting.record_reclamation(LifecycleClass::RowTtl, None, 0, 3),
		StuckOnset::FloorUnresolvable,
		"the same missing cutoff with work waiting behind it must still be reported"
	);
}

#[test]
fn every_class_is_present_from_construction() {
	let metrics = LifecycleMetrics::new();

	assert_eq!(
		metrics.report().len(),
		LifecycleClass::all().len(),
		"the report must enumerate every class before any of them has run"
	);
}

#[test]
fn a_slice_that_reclaims_nothing_on_a_stalled_floor_counts_as_stuck() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(100)), FloorTerm::QueryDoneUntil)), 0, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(100)), FloorTerm::QueryDoneUntil)), 0, 0);

	assert_eq!(
		metrics.snapshot(class).stuck_slices,
		1,
		"a repeated floor with no work done is a stuck class, not an idle one"
	);
}

#[test]
fn an_unresolvable_floor_counts_as_stuck_rather_than_silently_passing() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, None, 0, 0);

	assert_eq!(metrics.snapshot(class).stuck_slices, 1, "an unresolvable cutoff must be reported as stuck");
}

#[test]
fn an_advancing_floor_with_work_is_never_stuck() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(100)), FloorTerm::QueryDoneUntil)), 10, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(200)), FloorTerm::QueryDoneUntil)), 10, 0);

	let snapshot = metrics.snapshot(class);
	assert_eq!(snapshot.stuck_slices, 0, "a class making progress must not be flagged");
	assert_eq!(snapshot.work_done, 20, "work is cumulative across slices");
	assert_eq!(snapshot.floor_version, 200, "the floor reported is the most recent one");
}

#[test]
fn the_binding_term_is_reported_so_a_stuck_class_names_what_holds_it() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::BufferHistoricalGc;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 0);

	assert_eq!(
		metrics.snapshot(class).binding,
		Some(FloorTerm::LeaseMin),
		"the term that produced the cutoff must survive into the report"
	);
}

#[test]
fn an_unresolvable_floor_reports_no_binding_term() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 1, 0);

	metrics.record_reclamation(class, None, 0, 0);

	assert_eq!(metrics.snapshot(class).binding, None, "an unresolved floor must clear the binding term");
}

#[test]
fn progress_clears_the_stuck_streak_so_the_alarm_can_fire_again() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(20)), FloorTerm::LeaseMin)), 5, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(20)), FloorTerm::LeaseMin)), 0, 0);

	assert_eq!(metrics.snapshot(class).stuck_slices, 2, "stuck_slices stays cumulative across separate wedges");
}

#[test]
fn a_stalled_floor_with_no_eligible_work_is_stuck_but_not_an_alarm() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 0);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 0);

	assert_eq!(metrics.snapshot(class).stuck_slices, 1, "an idle stalled floor is still counted as stuck");
	assert_eq!(metrics.snapshot(class).backlog_hint, 0, "and reports nothing eligible");
}

#[test]
fn a_stalled_floor_with_work_waiting_reports_the_backlog() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 3);
	metrics.record_reclamation(class, Some((Floor::Version(CommitVersion(10)), FloorTerm::LeaseMin)), 0, 3);

	let snapshot = metrics.snapshot(class);
	assert_eq!(snapshot.stuck_slices, 1);
	assert_eq!(snapshot.backlog_hint, 3, "the eligible-work estimate must reach the report");
	assert_eq!(snapshot.binding, Some(FloorTerm::LeaseMin), "and name what is holding the floor down");
}

#[test]
fn classes_account_independently() {
	let metrics = LifecycleMetrics::new();

	metrics.record_reclamation(LifecycleClass::QueueDoneTtl, None, 0, 0);
	metrics.record_reclamation(
		LifecycleClass::RowTtl,
		Some((Floor::Version(CommitVersion(5)), FloorTerm::QueryDoneUntil)),
		3,
		0,
	);

	assert_eq!(metrics.snapshot(LifecycleClass::QueueDoneTtl).stuck_slices, 1);
	assert_eq!(metrics.snapshot(LifecycleClass::RowTtl).stuck_slices, 0);
	assert_eq!(metrics.snapshot(LifecycleClass::QueueDoneTtl).work_done, 0);
	assert_eq!(metrics.snapshot(LifecycleClass::RowTtl).work_done, 3);
}

#[test]
fn a_backlog_that_survives_a_full_budget_is_visible() {
	let metrics = LifecycleMetrics::new();
	let class = LifecycleClass::RowTtl;

	metrics.record_reclamation(
		class,
		Some((Floor::Version(CommitVersion(10)), FloorTerm::QueryDoneUntil)),
		1024,
		50_000,
	);
	metrics.record_budget_exhausted(class);

	let snapshot = metrics.snapshot(class);
	assert_eq!(snapshot.budget_exhausted_slices, 1);
	assert_eq!(snapshot.backlog_hint, 50_000, "the latest backlog estimate must be readable, not accumulated");
}

#[test]
fn an_abandoned_partition_cleanup_is_counted_for_its_class_only() {
	let metrics = LifecycleMetrics::new();

	metrics.record_abandoned_partition_cleanup(LifecycleClass::RowTtl);
	metrics.record_abandoned_partition_cleanup(LifecycleClass::RowTtl);

	assert_eq!(metrics.snapshot(LifecycleClass::RowTtl).abandoned_partition_cleanups, 2);
	for (class, snapshot) in metrics.report() {
		if class != LifecycleClass::RowTtl {
			assert_eq!(
				snapshot.abandoned_partition_cleanups,
				0,
				"a give-up must not leak into {}",
				class.name()
			);
		}
	}
}
