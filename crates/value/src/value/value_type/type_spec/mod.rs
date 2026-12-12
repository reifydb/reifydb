// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use serde::{Deserialize, Serialize};

use crate::value::value_type::ValueType;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TypeSpec {
	pub value_type: ValueType,
	pub optional: bool,
}

impl TypeSpec {
	pub const fn bare(ty: ValueType) -> Self {
		Self {
			value_type: ty,
			optional: false,
		}
	}

	pub const fn optional(ty: ValueType) -> Self {
		Self {
			value_type: ty,
			optional: true,
		}
	}
}

impl Display for TypeSpec {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		if self.optional {
			write!(f, "Option({})", self.value_type)
		} else {
			write!(f, "{}", self.value_type)
		}
	}
}
