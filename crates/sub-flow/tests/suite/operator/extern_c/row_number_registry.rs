// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// The operator row-number registry must map the same logical key to the same RowNumber on every
// apply, reporting is_new=false on reuse. Without that a windowed operator re-emits each window as
// a fresh Insert under a new row number.

use reifydb_sdk::flow::operator::NostateMount;
use reifydb_testing::sdk::operator::change::{row_ints, trigger, trigger_layout};

use super::Harness;
use crate::operator::common::RowNumberProbe;

#[test]
fn row_number_registry_persists_across_applies() {
	let mut harness = Harness::<NostateMount<RowNumberProbe>>::builder()
		.with_input_layout(trigger_layout().expect("the input layout builds"))
		.build()
		.expect("harness build");
	let layout = harness.output_layout();

	harness.apply(trigger()).expect("apply 1");
	harness.apply(trigger()).expect("apply 2");

	assert_eq!(row_ints(&layout, &harness[0]), vec![1, 1], "first apply freshly allocates row 1");
	assert_eq!(row_ints(&layout, &harness[1]), vec![1, 0], "second apply reuses row 1 (is_new=0)");
}
