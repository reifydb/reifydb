// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use super::WatermarkValue;
use crate::error::TransactionError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stamp(pub(crate) u64);

impl WatermarkValue for Stamp {
	fn merge(current: Self, provisional: bool, next: Self) -> Option<Self> {
		(provisional || next.0 > current.0).then_some(next)
	}

	fn encode(&self) -> Vec<u8> {
		self.0.to_be_bytes().to_vec()
	}

	fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
		let width: [u8; 8] = bytes.try_into().map_err(|_| TransactionError::WatermarkValueWidth {
			expected: 8,
			actual: bytes.len(),
		})?;
		Ok(Stamp(u64::from_be_bytes(width)))
	}
}
