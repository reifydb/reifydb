// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::record::{dimensions::Dimensions, extras::Extras};

#[test]
fn every_spec_fits_the_record_it_fills() {
	for spec in SPECS {
		assert!(
			spec.dims.len() <= Dimensions::MAX.count(),
			"{} declares {} dimensions but a record holds {}",
			spec.name,
			spec.dims.len(),
			Dimensions::MAX.count()
		);
		assert!(
			spec.extras.len() <= Extras::MAX.count(),
			"{} declares {} extras but a record holds {}",
			spec.name,
			spec.extras.len(),
			Extras::MAX.count()
		);
	}
}

#[test]
fn a_spec_name_resolves_only_itself() {
	for spec in SPECS {
		let found = spec_for(spec.name).expect("declared spec must resolve");
		assert_eq!(found.name, spec.name);
	}
	assert!(spec_for("flow::engine::process_batch").is_none(), "an unlisted span must opt out");
}

#[test]
fn only_a_deliberate_span_overrides_its_own_duration() {
	let overriding: Vec<&str> = SPECS.iter().filter(|s| s.duration_override.is_some()).map(|s| s.name).collect();
	assert_eq!(
		overriding,
		vec![
			"flow::engine::apply",
			"actor::mailbox::wait",
			"actor::handle",
			"transaction::commit::queue::parked",
			"flow::marker::hop",
			"flow::marker::read_to_commit",
			"flow::slice::input_age"
		],
		"a new duration override needs an explicit decision, not a default"
	);
}

#[test]
fn a_batched_state_read_is_counted_per_operator_like_a_single_one() {
	// Without its own spec a batched read vanishes from the profile and looks like time saved.
	let single = spec_for("flow::state::range").expect("the single read is profiled");
	let batched = spec_for("flow::state::group_range").expect("the batched read must be profiled");
	assert_eq!(batched.dims.len(), single.dims.len());
	for (batched, single) in batched.dims.iter().zip(single.dims) {
		assert_eq!(batched.field(), single.field());
	}
}
