// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{deserializer::KeyDeserializer, encoded::EncodedKey, serializer::KeySerializer};
use smallvec::{SmallVec, smallvec};

use super::KeyTag;
use crate::{
	interface::{catalog::metrics::MetricsId, store::Tier},
	key::{
		any::field::{Field, KeyFields, Width},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
	},
};

const SUBKEY_STORAGE: u8 = 0x01;

const ID_OBJECT: u8 = 0x00;
const ID_SYSTEM: u8 = 0x01;

const TIER_BUFFER: u8 = 0x00;
const TIER_PERSISTENT: u8 = 0x01;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MetricStorageKey {
	pub tier: Tier,
	pub id: MetricsId,
}

impl MetricStorageKey {
	pub fn new(tier: Tier, id: MetricsId) -> Self {
		Self {
			tier,
			id,
		}
	}

	pub fn encoded(tier: Tier, id: MetricsId) -> EncodedKey {
		Self::new(tier, id).encode()
	}

	pub fn prefix() -> EncodedKey {
		subkey_prefix(SUBKEY_STORAGE)
	}
}

impl MetricStorageKey {
	pub const TAG: KeyTag = KeyTag::Metric;

	pub fn encode(&self) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(13);
		serializer.extend_u8(Self::TAG as u8).extend_u8(SUBKEY_STORAGE).extend_u8(tier_to_byte(self.tier));
		extend_metrics_id(&mut serializer, self.id);
		serializer.to_encoded_key()
	}

	pub fn decode(key: &EncodedKey) -> Option<Self> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		read_subkey(&mut de, Self::TAG, SUBKEY_STORAGE)?;

		let tier = byte_to_tier(de.read_u8().ok()?)?;
		let id = read_metrics_id(&mut de)?;
		if !de.is_empty() {
			return None;
		}

		Some(Self {
			tier,
			id,
		})
	}
}

fn subkey_prefix(subkey: u8) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(2);
	serializer.extend_u8(KeyTag::Metric as u8).extend_u8(subkey);
	serializer.to_encoded_key()
}

fn read_subkey(de: &mut KeyDeserializer, kind: KeyTag, subkey: u8) -> Option<()> {
	let decoded: KeyTag = de.read_u8().ok()?.try_into().ok()?;
	if decoded != kind {
		return None;
	}
	if de.read_u8().ok()? != subkey {
		return None;
	}
	Some(())
}

fn extend_metrics_id(serializer: &mut KeySerializer, id: MetricsId) {
	match id {
		MetricsId::Object(object) => {
			serializer.extend_u8(ID_OBJECT).extend_object_id(object);
		}
		MetricsId::System => {
			serializer.extend_u8(ID_SYSTEM);
		}
	}
}

fn read_metrics_id(de: &mut KeyDeserializer) -> Option<MetricsId> {
	match de.read_u8().ok()? {
		ID_OBJECT => Some(MetricsId::Object(de.read_object_id().ok()?)),
		ID_SYSTEM => Some(MetricsId::System),
		_ => None,
	}
}

fn tier_to_byte(tier: Tier) -> u8 {
	match tier {
		Tier::Buffer => TIER_BUFFER,
		Tier::Persistent => TIER_PERSISTENT,
	}
}

fn byte_to_tier(byte: u8) -> Option<Tier> {
	match byte {
		TIER_BUFFER => Some(Tier::Buffer),
		TIER_PERSISTENT => Some(Tier::Persistent),
		_ => None,
	}
}

fn extend_metrics_id_fields<'a>(out: &mut SmallVec<[Field<'a>; 6]>, id: MetricsId) {
	match id {
		MetricsId::Object(object) => {
			out.push(Field::UDesc(Width::U8, ID_OBJECT as u128));
			out.push(Field::UAsc(Width::U8, object.type_tag() as u128));
			out.push(Field::UDesc(Width::U64, object.as_u64() as u128));
		}
		MetricsId::System => out.push(Field::UDesc(Width::U8, ID_SYSTEM as u128)),
	}
}

impl KeyFields for MetricStorageKey {
	fn fields(&self) -> SmallVec<[Field<'_>; 6]> {
		let mut out: SmallVec<[Field<'_>; 6]> = smallvec![
			Field::UDesc(Width::U8, SUBKEY_STORAGE as u128),
			Field::UDesc(Width::U8, tier_to_byte(self.tier) as u128),
		];
		extend_metrics_id_fields(&mut out, self.id);
		out
	}
}

#[cfg(test)]
mod tests;
