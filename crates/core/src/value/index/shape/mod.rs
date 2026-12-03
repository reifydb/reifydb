// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod align;

use std::{alloc, ops::Deref, sync::Arc};

use align::Align;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{error::CoreError, sort::SortDirection, value::index::encoded::EncodedIndexKey};

#[derive(Debug, Clone)]
pub struct IndexShape(Arc<IndexShapeInner>);

impl Deref for IndexShape {
	type Target = IndexShapeInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl IndexShape {
	pub fn new(types: &[ValueType], directions: &[SortDirection]) -> Result<Self, ValueError> {
		if types.len() != directions.len() {
			return Err(CoreError::IndexTypesDirectionsMismatch {
				types_len: types.len(),
				directions_len: directions.len(),
			}
			.into());
		}

		for typ in types {
			if matches!(typ, ValueType::Utf8 | ValueType::Blob | ValueType::Digest { .. }) {
				return Err(CoreError::IndexVariableLengthNotSupported.into());
			}
		}

		Ok(Self(Arc::new(IndexShapeInner::new(types, directions))))
	}
}

#[derive(Debug)]
pub struct IndexShapeInner {
	pub fields: Vec<IndexField>,
	pub total_size: usize,
	pub bitvec_size: usize,
	pub alignment: usize,
}

#[derive(Debug)]
pub struct IndexField {
	pub offset: usize,
	pub size: usize,
	pub align: usize,
	pub value: ValueType,
	pub direction: SortDirection,
}

impl IndexShapeInner {
	fn new(types: &[ValueType], directions: &[SortDirection]) -> Self {
		assert!(!types.is_empty());
		assert_eq!(types.len(), directions.len());

		let num_fields = types.len();
		let bitvec_bytes = num_fields.div_ceil(8);

		let mut offset = bitvec_bytes;
		let mut fields = Vec::with_capacity(num_fields);
		let mut align_max = Align::new(1);

		for (i, value) in types.iter().enumerate() {
			let size = value.size();
			let align = value.alignment();

			offset = align_up(offset, align);
			fields.push(IndexField {
				offset,
				size,
				align,
				value: value.clone(),
				direction: directions[i].clone(),
			});

			offset += size;
			align_max = align_max.max(Align::new(align));
		}

		let total_size = align_up(offset, align_max.bytes());

		IndexShapeInner {
			fields,
			total_size,
			alignment: align_max.bytes(),
			bitvec_size: bitvec_bytes,
		}
	}

	pub fn allocate_key(&self) -> EncodedIndexKey {
		let layout = alloc::Layout::from_size_align(self.total_size, self.alignment).unwrap();
		unsafe {
			let ptr = alloc::alloc_zeroed(layout);
			if ptr.is_null() {
				alloc::handle_alloc_error(layout);
			}
			let vec = Vec::from_raw_parts(ptr, self.total_size, self.total_size);
			EncodedIndexKey::new(vec)
		}
	}

	pub const fn data_offset(&self) -> usize {
		self.bitvec_size
	}

	pub fn value(&self, index: usize) -> ValueType {
		self.fields[index].value.clone()
	}

	pub fn direction(&self, index: usize) -> &SortDirection {
		&self.fields[index].direction
	}
}

fn align_up(offset: usize, align: usize) -> usize {
	(offset + align - 1) & !(align - 1)
}

#[cfg(test)]
pub mod tests;
