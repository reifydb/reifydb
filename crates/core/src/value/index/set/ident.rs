// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use reifydb_value::{
	reifydb_assertions,
	value::{
		identity::IdentityId,
		uuid::{Uuid4, Uuid7},
	},
};
use uuid::Uuid;

use crate::{
	sort::SortDirection,
	value::index::{encoded::EncodedIndexKey, shape::IndexShape},
};

impl IndexShape {
	pub fn set_uuid4(&self, key: &mut EncodedIndexKey, index: usize, value: Uuid4) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uuid4);
		}
		key.set_valid(index, true);

		let uuid: Uuid = value.into();
		let uuid_bytes = uuid.as_bytes();
		let mut bytes = [0u8; 16];
		bytes.copy_from_slice(uuid_bytes);

		if field.direction == SortDirection::Desc {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 16);
		}
	}

	pub fn set_uuid7(&self, key: &mut EncodedIndexKey, index: usize, value: Uuid7) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uuid7);
		}
		key.set_valid(index, true);

		let uuid: Uuid = value.into();
		let uuid_bytes = uuid.as_bytes();
		let mut bytes = [0u8; 16];
		bytes.copy_from_slice(uuid_bytes);

		if field.direction == SortDirection::Desc {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 16);
		}
	}

	pub fn set_identity_id(&self, key: &mut EncodedIndexKey, index: usize, value: IdentityId) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::IdentityId);
		}
		key.set_valid(index, true);

		let uuid: Uuid = value.0.into();
		let uuid_bytes = uuid.as_bytes();
		let mut bytes = [0u8; 16];
		bytes.copy_from_slice(uuid_bytes);

		if field.direction == SortDirection::Desc {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 16);
		}
	}

	pub fn set_none(&self, key: &mut EncodedIndexKey, index: usize) {
		let field = &self.fields[index];
		key.set_valid(index, false);

		let buf = key.make_mut();
		let start = field.offset;
		let end = start + field.size;
		buf[start..end].fill(0);
	}
}
