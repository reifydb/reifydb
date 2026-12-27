// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod shape_header {
	use reifydb_codec::row::{pod::EncodedPodRow, shape::RowFamily};
	use reifydb_model::return_internal_error;
	use reifydb_value::error::ValueError;

	pub(crate) fn encode(family: RowFamily, field_count: u16, columns: &[u64]) -> EncodedPodRow {
		let mut body = vec![family as u8];
		body.extend(field_count.to_be_bytes());
		body.extend(columns.iter().flat_map(|column| column.to_be_bytes()));
		EncodedPodRow::new(&body)
	}

	pub(crate) fn decode(row: &EncodedPodRow) -> Result<(RowFamily, u16, Vec<u64>), ValueError> {
		let Some((bytes, columns)) = row.body().split_first_chunk::<3>() else {
			return_internal_error!(
				"Row-shape header is {} bytes wide, expected at least 3. This indicates a corrupt shape header.",
				row.len()
			)
		};
		let Some(family) = RowFamily::from_u8(bytes[0]) else {
			return_internal_error!(
				"Row-shape header carries unknown family tag {}. This indicates a corrupt shape header.",
				bytes[0]
			)
		};
		let field_count = u16::from_be_bytes([bytes[1], bytes[2]]);
		let (columns, rest) = columns.as_chunks::<8>();
		if !rest.is_empty() || !(columns.is_empty() || columns.len() == usize::from(field_count)) {
			return_internal_error!(
				"Row-shape header names {} columns for {} fields. This indicates a corrupt shape header.",
				columns.len(),
				field_count
			)
		}
		Ok((family, field_count, columns.iter().map(|column| u64::from_be_bytes(*column)).collect()))
	}
}

pub(crate) mod shape_field {
	use once_cell::sync::Lazy;
	use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
	use reifydb_value::value::value_type::ValueType;

	pub(crate) const NAME: usize = 0;

	pub(crate) const TYPE_CONSTRAINT: usize = 1;

	pub(crate) const OFFSET: usize = 2;

	pub(crate) const SIZE: usize = 3;

	pub(crate) static SHAPE: Lazy<RowShape> = Lazy::new(|| {
		RowShape::new(
			RowFamily::Catalog,
			vec![
				RowShapeField::of("name", ValueType::Utf8),
				RowShapeField::of("type_constraint", ValueType::Blob),
				RowShapeField::of("offset", ValueType::Uint32),
				RowShapeField::of("size", ValueType::Uint32),
			],
		)
	});
}
