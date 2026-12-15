// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, duration::Duration};

use super::Coord;
use crate::window::coord::ByDateTime;

#[test]
fn floor_to_rounds_a_pre_epoch_instant_down_not_toward_zero() {
	let span = Duration::from_seconds(1).unwrap();
	assert_eq!(
		ByDateTime(DateTime::from_nanos(-1)).floor_to(span),
		ByDateTime(DateTime::from_nanos(-1_000_000_000))
	);
}
