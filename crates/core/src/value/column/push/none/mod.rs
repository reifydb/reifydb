// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::column::builder::ColumnBuilder;

impl ColumnBuilder {
	pub fn push_none(&mut self) {
		self.inner.append_null();
		self.optional = true;
	}
}

#[cfg(test)]
pub mod tests;
