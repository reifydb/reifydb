// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_handoff_domain_never_overstates_coverage_under_concurrent_writes_and_invalidates() {
	let total = sweep_until_raced::<D>();

	assert!(
		total.materializes > 100,
		"only {} spans claimed: nothing was ever claimed to overstate",
		total.materializes
	);
	assert!(
		total.materializes_raced > 0,
		"no materialize was refused by a token across every attempt, so the claim-versus-shrink race never ran"
	);
	assert_eq!(
		total.evictions, 0,
		"a materialize that does not fit is refused whole, so nothing on this domain can push the budget over"
	);
}

#[test]
fn an_admitting_domain_never_overstates_coverage_under_concurrent_writes_and_evictions() {
	let total = sweep_until_raced::<A>();

	assert!(
		total.materializes > 100,
		"only {} spans claimed: nothing was ever claimed to overstate",
		total.materializes
	);
	assert!(
		total.evictions > 100,
		"only {} evictions: the byte budget never forced the retraction path",
		total.evictions
	);
	assert!(
		total.materializes_raced > 0,
		"no materialize was refused by a token across every attempt, so the claim-versus-shrink race never ran"
	);
}
