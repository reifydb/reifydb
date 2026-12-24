// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowShapeField;
use reifydb_sdk::flow::operator::view::{ColumnsView, in_process::InProcessColumnsView};
use reifydb_testing::sdk::{
	binding::Binding,
	builders::{TestOperatorRowBuilder, row_batch},
	laid::LaidRows,
};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::{ValueType, type_spec::TypeSpec},
};

const MINTS: DictionaryId = DictionaryId(7);

fn batch() -> LaidRows {
	let row = TestOperatorRowBuilder::new(1)
		.with_values(vec![
			Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U32(4), TypeSpec::bare(ValueType::Utf8)),
			Value::float64(1.5),
		])
		.with_fields(vec![
			RowShapeField::new(
				"quote",
				TypeConstraint::dictionary(MINTS, ValueType::Uint32, TypeSpec::bare(ValueType::Utf8)),
			),
			RowShapeField::of("loose", ValueType::dictionary_id_bare(ValueType::Utf8)),
			RowShapeField::of("price", ValueType::Float64),
		])
		.build();
	row_batch(&row).unwrap()
}

fn answers(view: &impl ColumnsView) -> [Option<DictionaryId>; 4] {
	["quote", "loose", "price", "missing"].map(|name| view.dictionary_of(name).unwrap())
}

#[test]
fn a_dictionary_backed_column_names_its_dictionary_in_process() {
	// Without the dictionary id an operator cannot resolve a text constant to the entry ids it compares against.
	let batch = batch();
	assert_eq!(InProcessColumnsView::from(&batch).dictionary_of("quote").unwrap(), Some(MINTS));
}

#[test]
fn a_plain_or_unbound_or_missing_column_has_no_dictionary_in_process() {
	// A column with no bound dictionary must answer none, never some made up id the host would reject.
	let batch = batch();
	assert_eq!(answers(&InProcessColumnsView::from(&batch))[1..], [None, None, None]);
}

#[test]
fn columns_that_crossed_as_bytes_answer_exactly_like_in_process_columns() {
	// A plugin must see the same dictionary as an operator in process, otherwise its text constants never match.
	let batch = batch();
	let [direct, bytes] = Binding::ALL.map(|binding| binding.read_rows(&batch, |columns| answers(columns)));
	assert_eq!(direct, [Some(MINTS), None, None, None]);
	assert_eq!(bytes, direct);
}
