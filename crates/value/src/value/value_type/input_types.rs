// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ValueType;

#[derive(Debug, Clone)]
pub struct InputTypes(Vec<Vec<ValueType>>);

impl InputTypes {
	pub fn single(types: Vec<ValueType>) -> Self {
		Self(vec![types])
	}

	pub fn numeric() -> Self {
		Self::single(vec![
			ValueType::Int1,
			ValueType::Int2,
			ValueType::Int4,
			ValueType::Int64,
			ValueType::Int128,
			ValueType::Uint1,
			ValueType::Uint2,
			ValueType::Uint4,
			ValueType::Uint64,
			ValueType::Uint128,
			ValueType::Float4,
			ValueType::Float64,
			ValueType::DECIMAL,
		])
	}

	pub fn expected_at(&self, index: usize) -> &[ValueType] {
		self.0.get(index).map(|v| v.as_slice()).unwrap_or(&[])
	}
}
