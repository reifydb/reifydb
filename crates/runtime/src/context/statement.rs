// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::datetime::DateTime;

#[derive(Clone, Copy, Debug)]
pub struct StatementContext {
	pub time: DateTime,
}
