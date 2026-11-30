// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{f64, ptr};

use reifydb_value::{
	reifydb_assertions,
	value::{
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
	},
};
use uuid::Uuid;

use crate::{
	sort::SortDirection,
	value::index::{encoded::EncodedIndexKey, shape::IndexShape},
};

impl IndexShape {
	pub fn set_bool(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<bool>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Boolean);
		}
		key.set_valid(index, true);

		let byte_value = match field.direction {
			SortDirection::Asc => {
				if value.into() {
					1u8
				} else {
					0u8
				}
			}
			SortDirection::Desc => {
				if value.into() {
					0u8
				} else {
					1u8
				}
			}
		};

		// SAFETY: IndexShapeInner::new puts field.offset inside total_size, so the 1-byte write is in bounds.
		unsafe { ptr::write_unaligned(key.make_mut().as_mut_ptr().add(field.offset), byte_value) }
	}

	pub fn set_f32(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<f32>) {
		let field = &self.fields[index];
		let v = value.into();
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Float4);
			assert_eq!(
				v.to_bits(),
				reifydb_value::value::ordered_f32::OrderedF32::canonical(v).to_bits(),
				"set_f32: field {index} float {v:?} is not canonical"
			);
		}
		key.set_valid(index, true);

		let mut bytes = v.to_bits().to_be_bytes();

		if v.is_sign_negative() {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		} else {
			bytes[0] ^= 0x80;
		}

		if field.direction == SortDirection::Desc {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 4 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 4);
		}
	}

	pub fn set_f64(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<f64>) {
		let field = &self.fields[index];
		let v = value.into();
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Float8);
			assert_eq!(
				v.to_bits(),
				reifydb_value::value::ordered_f64::OrderedF64::canonical(v).to_bits(),
				"set_f64: field {index} float {v:?} is not canonical"
			);
		}
		key.set_valid(index, true);

		let mut bytes = v.to_bits().to_be_bytes();

		if v.is_sign_negative() {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		} else {
			bytes[0] ^= 0x80;
		}

		if field.direction == SortDirection::Desc {
			for b in bytes.iter_mut() {
				*b = !*b;
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_i8(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<i8>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Int1);
		}
		key.set_valid(index, true);

		let mut bytes = value.into().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset inside total_size, so the 1-byte write is in bounds.
		unsafe { ptr::write_unaligned(key.make_mut().as_mut_ptr().add(field.offset), bytes[0]) }
	}

	pub fn set_i16(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<i16>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Int2);
		}
		key.set_valid(index, true);

		let mut bytes = value.into().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 2 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 2);
		}
	}

	pub fn set_i32(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<i32>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Int4);
		}
		key.set_valid(index, true);

		let mut bytes = value.into().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 4 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 4);
		}
	}

	pub fn set_i64(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<i64>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Int8);
		}
		key.set_valid(index, true);

		let mut bytes = value.into().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_i128(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<i128>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Int16);
		}
		key.set_valid(index, true);

		let mut bytes = value.into().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 16);
		}
	}

	pub fn set_u8(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u8>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint1);
		}
		key.set_valid(index, true);

		let byte = match field.direction {
			SortDirection::Asc => value.into(),
			SortDirection::Desc => !value.into(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset inside total_size, so the 1-byte write is in bounds.
		unsafe { ptr::write_unaligned(key.make_mut().as_mut_ptr().add(field.offset), byte) }
	}

	pub fn set_u16(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u16>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint2);
		}
		key.set_valid(index, true);

		let bytes = match field.direction {
			SortDirection::Asc => value.into().to_be_bytes(),
			SortDirection::Desc => (!value.into()).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 2 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 2);
		}
	}

	pub fn set_u32(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u32>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint4);
		}
		key.set_valid(index, true);

		let bytes = match field.direction {
			SortDirection::Asc => value.into().to_be_bytes(),
			SortDirection::Desc => (!value.into()).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 4 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 4);
		}
	}

	pub fn set_u64(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u64>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint8);
		}
		key.set_valid(index, true);

		let bytes = match field.direction {
			SortDirection::Asc => value.into().to_be_bytes(),
			SortDirection::Desc => (!value.into()).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_u128(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u128>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint16);
		}
		key.set_valid(index, true);

		let bytes = match field.direction {
			SortDirection::Asc => value.into().to_be_bytes(),
			SortDirection::Desc => (!value.into()).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 16);
		}
	}

	pub fn set_row_number(&self, key: &mut EncodedIndexKey, index: usize, value: impl Into<u64>) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Uint8);
		}
		key.set_valid(index, true);

		let bytes = match field.direction {
			SortDirection::Asc => value.into().to_be_bytes(),
			SortDirection::Desc => (!value.into()).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_date(&self, key: &mut EncodedIndexKey, index: usize, value: Date) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Date);
		}
		key.set_valid(index, true);

		let days = value.to_days_since_epoch();
		let mut bytes = days.to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				bytes[0] ^= 0x80;
				for b in bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 4 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 4);
		}
	}

	pub fn set_datetime(&self, key: &mut EncodedIndexKey, index: usize, value: DateTime) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::DateTime);
		}
		key.set_valid(index, true);

		let order = value.to_order();
		let bytes = match field.direction {
			SortDirection::Asc => order.to_be_bytes(),
			SortDirection::Desc => (!order).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_time(&self, key: &mut EncodedIndexKey, index: usize, value: Time) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Time);
		}
		key.set_valid(index, true);

		let nanos = value.to_nanos_since_midnight();
		let bytes = match field.direction {
			SortDirection::Asc => nanos.to_be_bytes(),
			SortDirection::Desc => (!nanos).to_be_bytes(),
		};

		// SAFETY: IndexShapeInner::new puts field.offset + 8 inside total_size, so the copy stays in bounds.
		unsafe {
			ptr::copy_nonoverlapping(bytes.as_ptr(), key.make_mut().as_mut_ptr().add(field.offset), 8);
		}
	}

	pub fn set_duration(&self, key: &mut EncodedIndexKey, index: usize, value: Duration) {
		let field = &self.fields[index];
		reifydb_assertions! {
			assert_eq!(field.value, reifydb_value::value::value_type::ValueType::Duration);
		}
		key.set_valid(index, true);

		let mut months_bytes = value.get_months().to_be_bytes();
		let mut days_bytes = value.get_days().to_be_bytes();
		let mut nanos_bytes = value.get_nanos().to_be_bytes();

		match field.direction {
			SortDirection::Asc => {
				months_bytes[0] ^= 0x80;
				days_bytes[0] ^= 0x80;
				nanos_bytes[0] ^= 0x80;
			}
			SortDirection::Desc => {
				months_bytes[0] ^= 0x80;
				days_bytes[0] ^= 0x80;
				nanos_bytes[0] ^= 0x80;
				for b in months_bytes.iter_mut() {
					*b = !*b;
				}
				for b in days_bytes.iter_mut() {
					*b = !*b;
				}
				for b in nanos_bytes.iter_mut() {
					*b = !*b;
				}
			}
		}

		// SAFETY: IndexShapeInner::new puts field.offset + 16 inside total_size, so all three copies fit.
		unsafe {
			ptr::copy_nonoverlapping(
				months_bytes.as_ptr(),
				key.make_mut().as_mut_ptr().add(field.offset),
				4,
			);
			ptr::copy_nonoverlapping(
				days_bytes.as_ptr(),
				key.make_mut().as_mut_ptr().add(field.offset + 4),
				4,
			);
			ptr::copy_nonoverlapping(
				nanos_bytes.as_ptr(),
				key.make_mut().as_mut_ptr().add(field.offset + 8),
				8,
			);
		}
	}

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

#[cfg(test)]
pub mod tests;
