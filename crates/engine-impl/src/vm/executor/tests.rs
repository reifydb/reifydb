// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl Executor {
	pub(crate) fn testing() -> Self {
		Self(Services::testing())
	}
}
