// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing_chaos::operator::view::{MaterializedRow, OutputKey};
use reifydb_value::value::Value;

use super::*;

#[test]
fn outcome_match_does_not_panic() {
	let outcome = ChaosOutcome {
		context: ChaosContext::new(42),
		batches: vec![],
		operator_table: MaterializedView::empty(),
		oracle_table: MaterializedView::empty(),
		comparison: ComparisonResult::default(),
		divergence: None,
		corpus: Corpus::new(0, 0),
	};
	assert!(outcome.is_match());
	outcome.assert_matches();
}

#[test]
#[should_panic(expected = "chaos divergence")]
fn outcome_mismatch_panics_with_seed() {
	let mut op = MaterializedView::empty();
	op.insert(
		OutputKey::new(vec![Value::uint64(1u64)]),
		MaterializedRow::from_pairs(vec![("v".to_string(), Value::float64(2.0_f64))]),
	);
	let oracle = MaterializedView::empty();
	let outcome = ChaosOutcome {
		context: ChaosContext::new(12345),
		batches: vec![],
		operator_table: op.clone(),
		oracle_table: oracle.clone(),
		comparison: compare(&op, &oracle, &Tolerances::new()),
		divergence: None,
		corpus: Corpus::new(0, 0),
	};
	assert!(!outcome.is_match());
	outcome.assert_matches();
}

#[test]
fn derive_seed_is_deterministic_and_decorrelated() {
	assert_eq!(derive_seed(1, 1), derive_seed(1, 1));
	assert_ne!(derive_seed(1, 1), derive_seed(1, 2));
	assert_ne!(derive_seed(1, 1), derive_seed(2, 1));
}
