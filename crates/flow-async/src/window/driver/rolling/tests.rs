// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::flow::OperatorId, metrics::heap::DropCounts};
use reifydb_value::value::duration::Duration;

use super::RollingRunner;
use crate::window::coord::ByDateTime;

#[test]
fn the_rolling_runner_reports_sealed_and_immutable_drops_under_their_own_reasons() {
	let runner = RollingRunner::<ByDateTime>::new(
		OperatorId(1),
		Duration::from_seconds(10).unwrap(),
		Duration::zero(),
		None,
	);
	runner.sealed_drops.note(3);
	runner.immutable_drops.note(5);

	assert_eq!(
		runner.drops(),
		DropCounts {
			rows_in_sealed_windows: Some(3),
			changes_past_immutable: Some(5),
			..DropCounts::default()
		}
	);
}
