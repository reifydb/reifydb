// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::queue::claim_count::ClaimCount;

use super::*;

fn wire(wait_for: Option<&str>, lease_ttl: Option<&str>, count_max: Option<u32>) -> WireClaimRequest {
	WireClaimRequest {
		queue: "app::jobs".to_string(),
		worker: "w1".to_string(),
		count_max: count_max.map(ClaimCount::new),
		lease_ttl: lease_ttl.map(str::to_string),
		wait_for: wait_for.map(str::to_string),
	}
}

#[test]
fn test_an_absent_wait_for_is_a_non_blocking_claim() {
	let request = wire(None, None, None).into_claim_request().unwrap();

	assert!(request.wait_for.is_zero());
	assert_eq!(request.count_max, ClaimCount::new(1), "a claim with no max_n asks for a single item");
	assert!(request.lease_ttl.is_none(), "an absent lease ttl must defer to the server default");
}

#[test]
fn test_durations_are_parsed_from_their_rql_literal_form() {
	let request = wire(Some("25s"), Some("2m"), Some(10)).into_claim_request().unwrap();

	assert_eq!(request.wait_for.as_nanos().unwrap(), 25_000_000_000);
	assert_eq!(request.lease_ttl.unwrap().as_nanos().unwrap(), 120_000_000_000);
	assert_eq!(request.count_max, ClaimCount::new(10));
}

#[test]
fn test_a_malformed_duration_names_the_field_it_came_from() {
	let err = wire(Some("soon"), None, None).into_claim_request().unwrap_err();
	assert!(err.contains("wait_for"), "error must name the offending field, got: {err}");

	let err = wire(None, Some("forever"), None).into_claim_request().unwrap_err();
	assert!(err.contains("lease_ttl"), "error must name the offending field, got: {err}");
}
