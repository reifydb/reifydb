// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::to_extend;
use serde::{Deserialize, Serialize, Serializer};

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
			buf = extend_hash_key(value, buf);
		}
		Partition(xxh3_128(&buf).0)
	}
}

pub fn extend_hash_key(value: &Value, buf: Vec<u8>) -> Vec<u8> {
	to_extend(&HashKey(value), buf).expect("postcard serialization of a Value is total")
}

struct HashKey<'a>(&'a Value);

impl Serialize for HashKey<'_> {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		match self.0 {
			Value::Decimal(decimal) => {
				serializer.serialize_newtype_variant("Value", 23, "Decimal", &decimal.to_string())
			}
			Value::Any(inner) => serializer.serialize_newtype_variant("Value", 24, "Any", &HashKey(inner)),
			Value::List(items, _) => {
				serializer.serialize_newtype_variant("Value", 27, "List", &HashItems(items))
			}
			Value::Record(fields, _) => {
				serializer.serialize_newtype_variant("Value", 28, "Record", &HashFields(fields))
			}
			Value::Tuple(items, _) => {
				serializer.serialize_newtype_variant("Value", 29, "Tuple", &HashItems(items))
			}
			other => other.serialize(serializer),
		}
	}
}

struct HashItems<'a>(&'a [Value]);

impl Serialize for HashItems<'_> {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.collect_seq(self.0.iter().map(HashKey))
	}
}

struct HashFields<'a>(&'a [(String, Value)]);

impl Serialize for HashFields<'_> {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.collect_seq(self.0.iter().map(|(name, value)| (name, HashKey(value))))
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
