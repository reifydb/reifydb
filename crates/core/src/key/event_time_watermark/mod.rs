// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_macro::KeyCodec;

use super::{
	KeyTag,
	catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
};
use crate::{
	interface::catalog::object::ObjectId,
	key::{
		any::field::{Field, KeyFields, Width},
		bound::TaggedKeyBoundRange,
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = EventTimeWatermark)]
pub struct EventTimeWatermarkKey {
	pub object: ObjectId,
}

impl EventTimeWatermarkKey {
	pub fn new(object: impl Into<ObjectId>) -> Self {
		Self {
			object: object.into(),
		}
	}

	pub fn encoded(object: impl Into<ObjectId>) -> EncodedKey {
		Self::new(object).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[cfg(test)]
mod tests;
