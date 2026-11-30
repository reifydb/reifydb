// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_class_reclaimed_outside_the_lifecycle_subsystem_still_counts_as_covered() {
	let coverage = LifecycleCoverage::new();
	coverage.cover(LifecycleClass::RowTtl, "expire-silent");
	coverage.cover(LifecycleClass::QueueDoneTtl, "queue-subsystem");

	assert_eq!(coverage.owner(LifecycleClass::QueueDoneTtl), Some("queue-subsystem"));
	assert!(coverage.is_covered(LifecycleClass::RowTtl));
	assert!(
		!coverage.is_covered(LifecycleClass::EpochLog),
		"a class nobody claimed must stay uncovered so the report can still name it"
	);
}

#[test]
fn the_first_owner_of_a_class_keeps_it() {
	let coverage = LifecycleCoverage::new();
	coverage.cover(LifecycleClass::QueueDoneTtl, "queue-expire");
	coverage.cover(LifecycleClass::QueueDoneTtl, "someone-else");

	assert_eq!(coverage.owner(LifecycleClass::QueueDoneTtl), Some("queue-expire"));
	assert_eq!(coverage.len(), 1, "a second claim must not create a second entry");
}

#[test]
fn a_fresh_registry_claims_nothing() {
	let coverage = LifecycleCoverage::new();

	assert!(coverage.is_empty());
	for class in LifecycleClass::all() {
		assert!(!coverage.is_covered(*class), "{} must start uncovered", class.name());
		assert!(coverage.absence(*class).is_none(), "{} must start with no absence", class.name());
	}
}

#[test]
fn a_lane_declared_absent_is_explained_without_becoming_covered() {
	let coverage = LifecycleCoverage::new();
	coverage.absent(LifecycleClass::QueueDoneTtl, "no queue store registered");

	assert_eq!(coverage.absence(LifecycleClass::QueueDoneTtl), Some("no queue store registered"));
	assert!(
		!coverage.is_covered(LifecycleClass::QueueDoneTtl),
		"an absent lane has no executor, so it must not count as covered"
	);
	assert_eq!(coverage.owner(LifecycleClass::QueueDoneTtl), None);
}

#[test]
fn covering_a_class_never_declares_it_absent() {
	let coverage = LifecycleCoverage::new();
	coverage.cover(LifecycleClass::EpochLog, "epoch-log");

	assert!(
		coverage.absence(LifecycleClass::EpochLog).is_none(),
		"a class with an executor has no absence to report"
	);
}

#[test]
fn the_first_reason_a_lane_is_declared_absent_is_the_one_reported() {
	let coverage = LifecycleCoverage::new();
	coverage.absent(LifecycleClass::QueueDoneTtl, "no queue store registered");
	coverage.absent(LifecycleClass::QueueDoneTtl, "some later excuse");

	assert_eq!(coverage.absence(LifecycleClass::QueueDoneTtl), Some("no queue store registered"));
}
