// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::diagnostic::AstError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct StatementCount(usize);

impl StatementCount {
	pub const MAX: Self = Self(100_000);

	pub const fn statements(self) -> usize {
		self.0
	}

	pub(crate) fn add_one(&mut self, at: impl FnOnce() -> Fragment) -> Result<(), AstError> {
		if *self >= Self::MAX {
			return Err(AstError::TooManyStatements {
				fragment: at(),
			});
		}
		self.0 += 1;
		Ok(())
	}
}
