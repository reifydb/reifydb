// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	fmt::{self, Debug, Formatter},
	hash::{Hash, Hasher},
	sync::Arc,
};

use postcard::to_extend;
use serde::{
	Deserialize, Deserializer, Serialize, Serializer,
	de::{Error, Visitor},
};

use super::Value;

const INLINE_CAP: usize = 23;

#[derive(Clone)]
pub enum Partition {
	Inline {
		len: u8,
		buf: [u8; INLINE_CAP],
	},
	Shared(Arc<[u8]>),
}

impl Partition {
	pub const EMPTY: Partition = Partition::Inline {
		len: 0,
		buf: [0u8; INLINE_CAP],
	};

	pub const PAST_EVERY_ENCODING: Partition = Partition::Inline {
		len: 1,
		buf: {
			let mut buf = [0u8; INLINE_CAP];
			buf[0] = 0xff;
			buf
		},
	};

	pub fn from_encoded(bytes: &[u8]) -> Self {
		if bytes.len() <= INLINE_CAP {
			let mut buf = [0u8; INLINE_CAP];
			buf[..bytes.len()].copy_from_slice(bytes);
			Partition::Inline {
				len: bytes.len() as u8,
				buf,
			}
		} else {
			Partition::Shared(Arc::from(bytes))
		}
	}

	pub fn as_bytes(&self) -> &[u8] {
		match self {
			Partition::Inline {
				len,
				buf,
			} => &buf[..*len as usize],
			Partition::Shared(bytes) => bytes,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.as_bytes().is_empty()
	}

	pub fn prefix_end(&self) -> Option<Partition> {
		let bytes = self.as_bytes();
		let last = bytes.iter().rposition(|byte| *byte != 0xff)?;
		let mut end = bytes[..=last].to_vec();
		end[last] += 1;
		Some(Partition::from_encoded(&end))
	}
}

impl Default for Partition {
	fn default() -> Self {
		Partition::EMPTY
	}
}

impl Debug for Partition {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str("Partition(")?;
		for byte in self.as_bytes() {
			write!(f, "{byte:02x}")?;
		}
		f.write_str(")")
	}
}

impl PartialEq for Partition {
	fn eq(&self, other: &Self) -> bool {
		self.as_bytes() == other.as_bytes()
	}
}

impl Eq for Partition {}

impl PartialOrd for Partition {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Partition {
	fn cmp(&self, other: &Self) -> Ordering {
		self.as_bytes().cmp(other.as_bytes())
	}
}

impl Hash for Partition {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.as_bytes().hash(state)
	}
}

impl AsRef<[u8]> for Partition {
	fn as_ref(&self) -> &[u8] {
		self.as_bytes()
	}
}

impl Serialize for Partition {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_bytes(self.as_bytes())
	}
}

impl<'de> Deserialize<'de> for Partition {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct PartitionVisitor;

		impl<'de> Visitor<'de> for PartitionVisitor {
			type Value = Partition;

			fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
				f.write_str("the encoded bytes of a partition")
			}

			fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Partition, E> {
				Ok(Partition::from_encoded(bytes))
			}

			fn visit_byte_buf<E: Error>(self, bytes: Vec<u8>) -> Result<Partition, E> {
				Ok(Partition::from_encoded(&bytes))
			}
		}

		deserializer.deserialize_bytes(PartitionVisitor)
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
pub struct PartitionSpan {
	pub start: Partition,
	pub end: Option<Partition>,
}

impl PartitionSpan {
	pub fn prefixed(prefix: &Partition) -> Self {
		Self {
			start: prefix.clone(),
			end: prefix.prefix_end(),
		}
	}

	pub fn contains(&self, partition: &Partition) -> bool {
		*partition >= self.start && self.end.as_ref().is_none_or(|end| partition < end)
	}

	pub fn is_empty(&self) -> bool {
		self.end.as_ref().is_some_and(|end| *end <= self.start)
	}

	pub fn cover(self, other: PartitionSpan) -> PartitionSpan {
		let end = match (self.end, other.end) {
			(Some(left), Some(right)) => Some(left.max(right)),
			_ => None,
		};
		PartitionSpan {
			start: self.start.min(other.start),
			end,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanPartitions {
	All,
	One(Partition),
	Many(Vec<Partition>),
	Nothing,
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
