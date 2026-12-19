// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{
	ByteSink, deserializer::KeyDeserializer, encode_u64, encoded::EncodedKeyBuilder, serializer::KeySerializer,
};
use reifydb_value::error::ValueError;

use crate::{
	interface::catalog::{
		id::index::{IndexId, PrimaryKeyId},
		object::ObjectId,
	},
	return_internal_error,
};
pub mod dictionary;
pub mod handler;
pub mod index;
pub mod object;

pub fn serialize_object_id<B: ByteSink>(object: &ObjectId, out: &mut B) {
	out.push(object.type_tag());
	out.extend_from_slice(&encode_u64(object.as_u64()));
}

pub fn serialize_index_id<B: ByteSink>(index: &IndexId, out: &mut B) {
	match index {
		IndexId::Primary(PrimaryKeyId(id)) => {
			out.push(0x01);
			out.extend_from_slice(&encode_u64(*id));
		}
	}
}

pub trait KeySerializerCatalogExt {
	fn extend_object_id(&mut self, object: impl Into<ObjectId>) -> &mut Self;
	fn extend_index_id(&mut self, index: impl Into<IndexId>) -> &mut Self;
}

impl KeySerializerCatalogExt for KeySerializer {
	fn extend_object_id(&mut self, object: impl Into<ObjectId>) -> &mut Self {
		serialize_object_id(&object.into(), self);
		self
	}

	fn extend_index_id(&mut self, index: impl Into<IndexId>) -> &mut Self {
		serialize_index_id(&index.into(), self);
		self
	}
}

pub trait KeyDeserializerCatalogExt {
	fn read_object_id(&mut self) -> Result<ObjectId, ValueError>;
	fn read_index_id(&mut self) -> Result<IndexId, ValueError>;
}

impl KeyDeserializerCatalogExt for KeyDeserializer<'_> {
	fn read_object_id(&mut self) -> Result<ObjectId, ValueError> {
		if self.remaining() == 0 {
			return_internal_error!("Invalid ObjectId encoding: empty input");
		}
		let type_byte = self.read_raw(1)?[0];
		let id = self.read_u64()?;
		match ObjectId::from_type_tag(type_byte, id) {
			Some(object) => Ok(object),
			None => return_internal_error!("Invalid ObjectId type byte: 0x{:02x}.", type_byte),
		}
	}

	fn read_index_id(&mut self) -> Result<IndexId, ValueError> {
		if self.remaining() == 0 {
			return_internal_error!("Invalid IndexId encoding: empty input");
		}
		let type_byte = self.read_raw(1)?[0];
		let id = self.read_u64()?;
		match type_byte {
			0x01 => Ok(IndexId::Primary(PrimaryKeyId(id))),
			_ => return_internal_error!("Invalid IndexId type byte: 0x{:02x}.", type_byte),
		}
	}
}

pub trait EncodedKeyBuilderCatalogExt {
	fn object_id(self, object: impl Into<ObjectId>) -> Self;
	fn index_id(self, index: impl Into<IndexId>) -> Self;
}

impl EncodedKeyBuilderCatalogExt for EncodedKeyBuilder {
	fn object_id(mut self, object: impl Into<ObjectId>) -> Self {
		serialize_object_id(&object.into(), &mut self);
		self
	}

	fn index_id(mut self, index: impl Into<IndexId>) -> Self {
		serialize_index_id(&index.into(), &mut self);
		self
	}
}

#[cfg(test)]
mod tests;
