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
			ValueType::Int8,
			ValueType::Int16,
			ValueType::Int32,
			ValueType::Int64,
			ValueType::Int128,
			ValueType::Uint8,
			ValueType::Uint16,
			ValueType::Uint32,
			ValueType::Uint64,
			ValueType::Uint128,
			ValueType::Float32,
			ValueType::Float64,
			ValueType::DECIMAL,
		])
	}

	pub fn expected_at(&self, index: usize) -> &[ValueType] {
		self.0.get(index).map(|v| v.as_slice()).unwrap_or(&[])
	}
}
