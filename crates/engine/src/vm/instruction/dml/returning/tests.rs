// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use super::{Decoded, Image, entry_value};

fn symbols() -> Dictionary {
	Dictionary {
		id: DictionaryId(1),
		namespace: NamespaceId::SYSTEM,
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint64,
	}
}

fn image(cell: &Value) -> Image {
	let shape = RowShape::new(
		RowFamily::Table,
		vec![RowShapeField::new(
			"sym",
			TypeConstraint::dictionary(DictionaryId(1), ValueType::Uint64, TypeSpec::bare(ValueType::Utf8))
				.optional_if(true),
		)],
	);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_value(&mut row, 0, cell).expect("test row value must encode");
	Image {
		row_number: RowNumber(1),
		bytes: EncodedBytes::from(row.freeze()),
		shape,
	}
}

fn field_type() -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(ValueType::Utf8)
	}
}

#[test]
fn returning_a_dictionary_cell_whose_entry_is_missing_is_an_internal_error() {
	// A defined id with no entry is corruption; returning it as none would hand a client a value that was
	// never written.
	let image = image(&Value::dictionary_id(DictionaryEntryId::U64(5), TypeSpec::bare(ValueType::Utf8)));

	let result = entry_value(&symbols(), &Decoded::new(), &image, 0, &field_type());

	let err = format!("{:?}", result.expect_err("a missing entry must fail the returning row"));
	assert!(err.contains("symbols") && err.contains('5'), "the error must name the dictionary and the id: {err}");
}
