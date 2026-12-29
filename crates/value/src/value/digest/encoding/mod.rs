// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_bytes::ByteBuf;

use crate::value::{
	digest::{Digest, DigestError, inner_from_tag, inner_tag},
	value_type::scalar::ScalarType,
};

const VERSION: u64 = 1;

impl Digest {
	pub fn encode(&self) -> Vec<u8> {
		let mut out = Vec::new();
		write_varint(&mut out, VERSION);
		write_varint(&mut out, u64::from(inner_tag(self.inner).expect("digest inner type has a tag")));
		write_varint(&mut out, u64::from(self.accuracy));
		write_varint(&mut out, self.zero);
		write_varint(&mut out, self.negative_infinity);
		write_varint(&mut out, self.positive_infinity);
		write_store(&mut out, &self.negative);
		write_store(&mut out, &self.positive);
		out
	}

	pub fn decode(bytes: &[u8]) -> Result<Self, DigestError> {
		let mut reader = Reader {
			bytes,
			offset: 0,
		};
		let version = reader.varint()?;
		if version != VERSION {
			return Err(DigestError::UnknownVersion {
				version,
			});
		}
		let tag = reader.varint()?;
		let inner = inner_from_tag(tag).ok_or(DigestError::UnknownInnerTag {
			tag,
		})?;
		let accuracy = u32::try_from(reader.varint()?).map_err(|_| DigestError::AccuracyOutOfRange)?;
		let mut digest = Digest::new(inner, accuracy)?;
		digest.zero = reader.varint()?;
		digest.negative_infinity = reader.varint()?;
		digest.positive_infinity = reader.varint()?;
		digest.negative = reader.store()?;
		digest.positive = reader.store()?;
		if reader.offset != bytes.len() {
			return Err(DigestError::TrailingBytes {
				remaining: bytes.len() - reader.offset,
			});
		}
		if digest.inner == ScalarType::Duration
			&& (digest.negative_infinity != 0 || digest.positive_infinity != 0)
		{
			return Err(DigestError::NonFiniteDuration);
		}
		if digest.checked_count().is_none() {
			return Err(DigestError::CountOverflow);
		}
		Ok(digest)
	}
}

impl Serialize for Digest {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_bytes(&self.encode())
	}
}

impl<'de> Deserialize<'de> for Digest {
	fn deserialize<D>(deserializer: D) -> Result<Digest, D::Error>
	where
		D: Deserializer<'de>,
	{
		let bytes = ByteBuf::deserialize(deserializer)?;
		Digest::decode(&bytes).map_err(de::Error::custom)
	}
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
	while value >= 0x80 {
		out.push((value as u8) | 0x80);
		value >>= 7;
	}
	out.push(value as u8);
}

fn write_store(out: &mut Vec<u8>, store: &BTreeMap<i32, u64>) {
	write_varint(out, store.len() as u64);
	let mut previous: Option<i32> = None;
	for (&index, &count) in store {
		match previous {
			None => write_varint(out, zigzag(index)),
			Some(previous) => write_varint(out, (i64::from(index) - i64::from(previous)) as u64),
		}
		write_varint(out, count);
		previous = Some(index);
	}
}

fn zigzag(index: i32) -> u64 {
	u64::from(((index << 1) ^ (index >> 31)) as u32)
}

fn unzigzag(encoded: u32) -> i32 {
	((encoded >> 1) as i32) ^ -((encoded & 1) as i32)
}

struct Reader<'a> {
	bytes: &'a [u8],
	offset: usize,
}

impl Reader<'_> {
	fn varint(&mut self) -> Result<u64, DigestError> {
		let mut value = 0u64;
		let mut shift = 0u32;
		loop {
			let byte = *self.bytes.get(self.offset).ok_or(DigestError::Truncated)?;
			self.offset += 1;
			let low = u64::from(byte & 0x7f);
			if shift == 63 && low > 1 {
				return Err(DigestError::VarintOverflow);
			}
			value |= low << shift;
			if byte & 0x80 == 0 {
				if byte == 0 && shift > 0 {
					return Err(DigestError::NonMinimalVarint);
				}
				return Ok(value);
			}
			shift += 7;
			if shift > 63 {
				return Err(DigestError::VarintOverflow);
			}
		}
	}

	fn store(&mut self) -> Result<BTreeMap<i32, u64>, DigestError> {
		let len = self.varint()?;
		let mut store = BTreeMap::new();
		let mut previous: Option<i32> = None;
		for _ in 0..len {
			let index = match previous {
				None => {
					let encoded = u32::try_from(self.varint()?)
						.map_err(|_| DigestError::BucketIndexOutOfRange)?;
					unzigzag(encoded)
				}
				Some(previous) => {
					let delta = self.varint()?;
					if delta == 0 {
						return Err(DigestError::RepeatedBucketIndex {
							index: previous,
						});
					}
					i64::try_from(delta)
						.ok()
						.and_then(|delta| i64::from(previous).checked_add(delta))
						.and_then(|index| i32::try_from(index).ok())
						.ok_or(DigestError::BucketIndexOutOfRange)?
				}
			};
			let count = self.varint()?;
			if count == 0 {
				return Err(DigestError::ZeroBucketCount {
					index,
				});
			}
			store.insert(index, count);
			previous = Some(index);
		}
		Ok(store)
	}
}

#[cfg(test)]
mod tests;
