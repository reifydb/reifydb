// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::factory::time::at_millis;

use crate::window::coord::ByDateTime;

pub fn event_coord_at_millis(value: i64) -> ByDateTime {
	ByDateTime::of(&at_millis(value))
}

#[cfg(test)]
mod tests;
