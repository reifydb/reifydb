// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::value_type::ValueType;

impl ValueType {
	pub fn is_scalar(&self) -> bool {
		!matches!(
			self.inner_type(),
			ValueType::Any
				| ValueType::List(_) | ValueType::Record(_)
				| ValueType::Tuple(_) | ValueType::Digest { .. }
		)
	}
}

#[cfg(test)]
mod tests;
