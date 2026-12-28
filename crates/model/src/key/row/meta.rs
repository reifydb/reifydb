// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::shape::id::RowShapeId};
use reifydb_macro::KeyCodec;
use serde::{Deserialize, Serialize};

use crate::{
	interface::catalog::storage::StorageId,
	key::{
		any::field::{Field, KeyFields, Width},
		bound::TaggedKeyBoundRange,
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		tag::KeyTag,
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowSequence)]
pub struct RowSequenceKey {
	pub storage: StorageId,
}

impl RowSequenceKey {
	pub fn new(storage: StorageId) -> Self {
		Self {
			storage,
		}
	}

	pub fn encoded(storage: impl Into<StorageId>) -> EncodedKey {
		Self::new(storage.into()).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, KeyCodec, Hash)]
#[key(tag = RowSettings)]
pub struct RowSettingsKey {
	pub storage: StorageId,
}

impl RowSettingsKey {
	pub fn new(storage: StorageId) -> Self {
		Self {
			storage,
		}
	}

	pub fn encoded(storage: StorageId) -> EncodedKey {
		Self::new(storage).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowShape)]
pub struct RowShapeKey {
	pub id: RowShapeId,
}

impl RowShapeKey {
	pub fn new(id: RowShapeId) -> Self {
		Self {
			id,
		}
	}

	pub fn encoded(id: RowShapeId) -> EncodedKey {
		Self::new(id).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowShapeField)]
pub struct RowShapeFieldKey {
	pub shape_id: RowShapeId,
	pub field_index: u16,
}

impl RowShapeFieldKey {
	pub fn new(shape_id: RowShapeId, field_index: u16) -> Self {
		Self {
			shape_id,
			field_index,
		}
	}

	pub fn encoded(shape_id: RowShapeId, field_index: u16) -> EncodedKey {
		Self::new(shape_id, field_index).encode()
	}

	pub fn full_scan(shape_id: RowShapeId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U32, shape_id.0 as u128)])
	}
}
