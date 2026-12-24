// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::typed::{Edge, OpaqueKey};

use super::{GapHistogram, ScanPlan, Segment, gap_guard::GapGuard, plan};
use crate::cache::coverage::interval::{CoverageSet, Interval};

fn edge(bytes: &[u8]) -> Edge<OpaqueKey> {
	Edge::of(bytes)
}

fn interval_of(segment: &Segment<OpaqueKey>) -> &Interval<OpaqueKey> {
	match segment {
		Segment::Resident(interval) => interval,
		Segment::Gap {
			interval,
			..
		} => interval,
	}
}

fn is_gap(segment: &Segment<OpaqueKey>) -> bool {
	matches!(segment, Segment::Gap { .. })
}

fn counted(gaps: usize, exempt_gaps: usize, degraded: bool) -> ScanPlan<OpaqueKey> {
	ScanPlan {
		segments: Vec::new(),
		gaps,
		exempted: exempt_gaps,
		degraded,
	}
}

fn punched() -> CoverageSet<OpaqueKey> {
	let mut coverage = CoverageSet::new();
	coverage.extend(edge(b"b"), Edge::of(b"c"));
	coverage.extend(edge(b"d"), Edge::of(b"e"));
	coverage.extend(edge(b"f"), Edge::of(b"g"));
	coverage.extend(edge(b"h"), Edge::of(b"i"));
	coverage.extend(edge(b"j"), Edge::of(b"k"));
	coverage
}

#[test]
fn full_plan_is_one_non_exempt_gap_spanning_the_whole_range() {
	let plan = ScanPlan::full(Interval::new(edge(b"a"), Edge::of(b"m")));

	assert_eq!(plan.segments.len(), 1);
	assert_eq!(
		plan.segments[0],
		Segment::Gap {
			interval: Interval::new(edge(b"a"), Edge::of(b"m")),
			exempt: false,
		}
	);
	assert_eq!(plan.gaps, 1);
	assert_eq!(plan.exempted, 0);
	assert!(plan.degraded);
}

#[test]
fn empty_coverage_plans_one_gap_over_the_whole_range() {
	let coverage = CoverageSet::new();

	let plan = plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::DEFAULT, |_| false);

	assert_eq!(plan.segments.len(), 1);
	assert_eq!(interval_of(&plan.segments[0]), &Interval::new(edge(b"a"), Edge::of(b"m")));
	assert!(is_gap(&plan.segments[0]));
	assert_eq!(plan.gaps, 1);
	assert_eq!(plan.exempted, 0);
	assert!(!plan.degraded);
}

#[test]
fn total_coverage_plans_one_ram_segment_and_no_gaps() {
	let mut coverage = CoverageSet::new();
	coverage.extend(edge(b"a"), Edge::Top);

	let plan = plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::DEFAULT, |_| false);

	assert_eq!(plan.segments, vec![Segment::Resident(Interval::new(edge(b"a"), Edge::of(b"m")))]);
	assert_eq!(plan.gaps, 0);
	assert_eq!(plan.exempted, 0);
	assert!(!plan.degraded);
}

#[test]
fn plan_alternates_ram_and_gap_leaving_no_hole() {
	let mut coverage = CoverageSet::new();
	coverage.extend(edge(b"a"), Edge::of(b"d"));
	coverage.extend(edge(b"f"), Edge::of(b"h"));

	let plan = plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::DEFAULT, |_| false);

	assert_eq!(
		plan.segments,
		vec![
			Segment::Resident(Interval::new(edge(b"a"), Edge::of(b"d"))),
			Segment::Gap {
				interval: Interval::new(edge(b"d"), Edge::of(b"f")),
				exempt: false,
			},
			Segment::Resident(Interval::new(edge(b"f"), Edge::of(b"h"))),
			Segment::Gap {
				interval: Interval::new(edge(b"h"), Edge::of(b"m")),
				exempt: false,
			},
		]
	);

	assert_eq!(interval_of(&plan.segments[0]).start, edge(b"a"));
	assert_eq!(interval_of(plan.segments.last().unwrap()).end, Edge::of(b"m"));
	for pair in plan.segments.windows(2) {
		assert_eq!(interval_of(&pair[0]).end, interval_of(&pair[1]).start);
		assert_ne!(is_gap(&pair[0]), is_gap(&pair[1]));
	}
}

#[test]
fn exempt_gaps_do_not_trip_the_guard() {
	let coverage = punched();

	let plan =
		plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::new(1), |interval| interval.start != edge(b"a"));

	assert_eq!(plan.gaps, 6);
	assert_eq!(plan.exempted, 5);
	assert!(!plan.degraded);
	assert_eq!(plan.segments.len(), 11);
}

#[test]
fn non_exempt_gaps_beyond_the_guard_degrade_to_one_full_scan() {
	let coverage = punched();

	let plan = plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::DEFAULT, |_| false);

	assert!(plan.degraded);
	assert_eq!(
		plan.segments,
		vec![Segment::Gap {
			interval: Interval::new(edge(b"a"), Edge::of(b"m")),
			exempt: false,
		}]
	);
	assert_eq!(plan.gaps, 1);
	assert_eq!(plan.exempted, 0);
}

#[test]
fn non_exempt_gaps_exactly_at_the_guard_are_served() {
	let coverage = punched();

	let plan = plan(&coverage, edge(b"a"), Edge::of(b"m"), GapGuard::new(6), |_| false);

	assert!(!plan.degraded);
	assert_eq!(plan.gaps, 6);
	assert_eq!(plan.segments.len(), 11);
}

#[test]
fn unbounded_upper_end_keeps_its_trailing_gap_open() {
	let mut coverage = CoverageSet::new();
	coverage.extend(edge(b"d"), Edge::of(b"f"));

	let plan = plan(&coverage, edge(b"a"), Edge::Top, GapGuard::DEFAULT, |_| false);

	assert_eq!(
		plan.segments,
		vec![
			Segment::Gap {
				interval: Interval::new(edge(b"a"), Edge::of(b"d")),
				exempt: false,
			},
			Segment::Resident(Interval::new(edge(b"d"), Edge::of(b"f"))),
			Segment::Gap {
				interval: Interval::new(edge(b"f"), Edge::Top),
				exempt: false,
			},
		]
	);
	assert_eq!(plan.gaps, 2);
}

#[test]
fn empty_range_plans_nothing() {
	let coverage = punched();

	let inverted = plan(&coverage, edge(b"m"), Edge::of(b"a"), GapGuard::DEFAULT, |_| false);
	assert!(inverted.segments.is_empty());
	assert_eq!(inverted.gaps, 0);
	assert!(!inverted.degraded);

	let degenerate = plan(&coverage, edge(b"d"), Edge::of(b"d"), GapGuard::DEFAULT, |_| false);
	assert!(degenerate.segments.is_empty());
	assert_eq!(degenerate.gaps, 0);
	assert!(!degenerate.degraded);
}

#[test]
fn histogram_buckets_by_non_exempt_gap_count() {
	let mut histogram = GapHistogram::new();
	histogram.record(&counted(5, 3, false));
	histogram.record(&counted(3, 0, false));

	assert_eq!(histogram.slots(), [0, 0, 1, 1, 0, 0, 0, 0]);
	assert_eq!(histogram.scans(), 2);
}

#[test]
fn histogram_wide_slots_absorb_their_whole_range() {
	let mut histogram = GapHistogram::new();
	for gaps in [5, 6, 7, 8] {
		histogram.record(&counted(gaps, 0, false));
	}
	histogram.record(&counted(9, 0, false));
	histogram.record(&counted(16, 0, false));
	histogram.record(&counted(17, 0, false));
	histogram.record(&counted(1000, 0, false));

	assert_eq!(histogram.slots(), [0, 0, 0, 0, 0, 4, 2, 2]);
	assert_eq!(histogram.scans(), 8);
}

#[test]
fn histogram_counts_degraded_plans_separately() {
	let mut histogram = GapHistogram::new();
	histogram.record(&counted(1, 0, true));
	histogram.record(&counted(1, 0, true));
	histogram.record(&counted(1, 0, false));

	assert_eq!(histogram.degraded(), 2);
	assert_eq!(histogram.scans(), 3);
	assert_eq!(histogram.slots()[1], 3);
}

#[test]
fn histogram_median_is_none_without_scans() {
	assert_eq!(GapHistogram::new().median(), None);
}

#[test]
fn histogram_median_is_where_half_the_scans_have_accumulated() {
	let mut histogram = GapHistogram::new();
	histogram.record(&counted(1, 0, false));
	histogram.record(&counted(2, 0, false));
	histogram.record(&counted(3, 0, false));
	histogram.record(&counted(10, 0, false));

	assert_eq!(histogram.median(), Some(2));
}

#[test]
fn histogram_median_reports_the_lower_bound_of_a_wide_slot() {
	let mut histogram = GapHistogram::new();
	histogram.record(&counted(12, 0, false));
	histogram.record(&counted(13, 0, false));

	assert_eq!(histogram.median(), Some(9));
}

#[test]
fn histogram_merge_sums_slots_scans_and_degraded() {
	let mut left = GapHistogram::new();
	left.record(&counted(0, 0, false));
	left.record(&counted(2, 0, true));

	let mut right = GapHistogram::new();
	right.record(&counted(2, 0, false));
	right.record(&counted(9, 0, true));

	left.merge(&right);

	assert_eq!(left.slots(), [1, 0, 2, 0, 0, 0, 1, 0]);
	assert_eq!(left.scans(), 4);
	assert_eq!(left.degraded(), 2);
}
