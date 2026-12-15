// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{due_batch::DueBatch, *};

#[test]
fn the_due_batch_defaults_and_survives_an_override() {
	assert_eq!(WindowEngineConfig::builder().build().due_batch(), DueBatch::DEFAULT.windows());
	assert_eq!(WindowEngineConfig::builder().due_batch(9).build().due_batch(), 9);
}
