// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_fresh_counter_starts_at_zero() {
	let retractions = Retractions::new();
	assert_eq!(retractions.token(), 0);
	assert!(retractions.unchanged(0));
}

#[test]
fn the_default_matches_new() {
	assert_eq!(Retractions::default().token(), Retractions::new().token());
}

#[test]
fn record_moves_the_token() {
	let retractions = Retractions::new();
	let token = retractions.token();
	retractions.record();
	assert_ne!(retractions.token(), token);
	assert!(!retractions.unchanged(token));
}

#[test]
fn every_record_moves_the_token_again() {
	let retractions = Retractions::new();
	let mut seen = vec![retractions.token()];
	for _ in 0..8 {
		retractions.record();
		let token = retractions.token();
		assert!(!seen.contains(&token));
		seen.push(token);
	}
}

#[test]
fn unchanged_holds_across_a_read_that_records_nothing() {
	let retractions = Retractions::new();
	retractions.record();
	let token = retractions.token();
	assert_eq!(retractions.token(), token);
	assert!(retractions.unchanged(token));
}
