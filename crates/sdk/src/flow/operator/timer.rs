// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::state::timer::TimerKind;
use reifydb_value::value::datetime::DateTime;

#[derive(Debug, PartialEq)]
pub struct Timer<'a> {
	pub due: DateTime,
	pub kind: TimerKind,
	pub key: &'a [u8],
}
