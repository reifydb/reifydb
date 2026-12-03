// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{due_batch::DueBatch, *};
use crate::window::coord::ByDateTime;

#[test]
fn the_due_batch_defaults_and_survives_an_override() {
	assert_eq!(WindowEngineConfig::builder().build().due_batch(), DueBatch::DEFAULT.windows());
	assert_eq!(WindowEngineConfig::builder().due_batch(9).build().due_batch(), 9);
}

#[test]
fn a_carry_config_forwards_its_base() {
	let config: TumblingCarryConfig<ByDateTime> =
		TumblingCarryConfig::builder(WindowEngineConfig::builder().due_batch(7).build())
			.immutable(None)
			.build();

	assert_eq!(config.base().due_batch(), 7, "the carry config must not detach a fresh base");
}
