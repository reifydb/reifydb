// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::to_extend;
use serde::{Deserialize, Serialize};

use super::Value;
use crate::util::hash::xxh3_128;

#[repr(transparent)]
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Partition(pub u128);

impl Partition {
	pub fn of(values: &[Value]) -> Self {
		let mut buf: Vec<u8> = Vec::new();
		for value in values {
			buf = to_extend(value, buf).expect("postcard serialization of a Value is total");
		}
		Partition(xxh3_128(&buf).0)
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanPartitions {
	All,
	One(Partition),
	Many(Vec<Partition>),
	Nothing,
}

impl From<u128> for Partition {
	fn from(value: u128) -> Self {
		Partition(value)
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
