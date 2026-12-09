// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{FloorTerm, LifecycleClass};

#[test]
fn every_class_declares_a_floor_term_for_exactly_the_data_it_reclaims() {
	for class in LifecycleClass::all() {
		if class.reclaims_versioned_data() {
			assert!(
				!class.floor_terms().is_empty(),
				"{class} declares no floor term, so nothing bounds what it deletes"
			);
		} else {
			assert!(
				class.floor_terms().is_empty(),
				"{class} reclaims no versioned data, so a version floor cannot be what bounds it"
			);
		}
	}
}

#[test]
fn class_names_are_unique_so_metrics_and_reports_cannot_collide() {
	let mut names: Vec<&str> = LifecycleClass::all().iter().map(|c| c.name()).collect();
	let total = names.len();
	names.sort_unstable();
	names.dedup();

	assert_eq!(names.len(), total, "two classes share a name; their metrics and report lines would merge");
}

#[test]
fn row_expiry_classes_are_not_hostage_to_readers_of_other_data() {
	{
		let class = LifecycleClass::RowTtl;
		assert!(
			!class.constrained_by(FloorTerm::LeaseMin),
			"{class} must not be pinned by an operator-state lease"
		);
		assert!(
			!class.constrained_by(FloorTerm::QueryDoneUntil),
			"{class} must not be pinned by an in-flight query; transactional discovery protects it"
		);
	}
}

#[test]
fn version_history_classes_respect_every_reader_of_a_snapshot() {
	let class = LifecycleClass::BufferHistoricalGc;

	for term in [FloorTerm::QueryDoneUntil, FloorTerm::LeaseMin] {
		assert!(
			class.constrained_by(term),
			"{class} must keep the {term} term: it protects {}",
			term.protects()
		);
	}
}

#[test]
fn a_lagging_ephemeral_subscription_must_not_pin_buffer_history_between_batches() {
	assert!(
		LifecycleClass::BufferHistoricalGc.constrained_by(FloorTerm::LeaseMin),
		"an in-flight subscription batch protects its reads through its lease, so LeaseMin must stay"
	);
}

#[test]
fn the_flush_floor_tracks_live_positions() {
	assert!(
		LifecycleClass::PersistentFlush.constrained_by(FloorTerm::ConsumerPosition),
		"flushing the in-memory buffer may only be held back by a reader that is live now"
	);
}

#[test]
fn the_epoch_log_is_bounded_by_the_longest_ttl_it_must_still_answer() {
	assert!(
		LifecycleClass::EpochLog.constrained_by(FloorTerm::Horizon),
		"pruning epoch samples inside the history horizon would make long ttls unresolvable"
	);
}

#[test]
fn the_query_done_until_is_read_before_the_leases_in_every_class_that_reads_both() {
	for class in LifecycleClass::all() {
		let terms = class.floor_terms();
		let query = terms.iter().position(|term| *term == FloorTerm::QueryDoneUntil);
		let lease = terms.iter().position(|term| *term == FloorTerm::LeaseMin);
		if let (Some(query), Some(lease)) = (query, lease) {
			assert!(query < lease, "{class} reads the leases before the query done until: {terms:?}");
		}
	}
}
