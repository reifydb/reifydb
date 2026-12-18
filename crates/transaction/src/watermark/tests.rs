// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, value::datetime::DateTime};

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

#[test]
fn a_datetime_value_of_the_wrong_width_is_rejected() {
	// Reading 4 or 16 bytes as 8 invents an event time nobody wrote and moves the ttl floor.
	assert_eq!(DateTime::decode(&[0u8; 4]).unwrap_err().0.code, "TXN_028");
	assert_eq!(DateTime::decode(&[0u8; 16]).unwrap_err().0.code, "TXN_028");
}

#[test]
fn a_datetime_value_keeps_nanoseconds_through_encode() {
	// A value rounded to milliseconds lowers the watermark after a restart, so rows a ns old would outlive their
	// ttl.
	for time in [DateTime::from_nanos(1_766_016_000_000_000_123), DateTime::from_nanos(-5)] {
		assert_eq!(time.encode().len(), 8);
		assert_eq!(DateTime::decode(&time.encode()).unwrap(), time);
	}
}
