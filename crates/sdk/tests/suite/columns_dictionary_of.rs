// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::shape::RowShapeField;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_sdk::flow::operator::{
	change::BorrowedChange,
	extern_c::binding::{arena::Arena, marshal::InputShapes},
	view::{ColumnsView, in_process::InProcessColumnsView},
};
use reifydb_testing::sdk::{
	builders::{TestOperatorRowBuilder, row_batch},
	laid::LaidRows,
};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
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

fn bound_batch() -> LaidRows {
	let row = TestOperatorRowBuilder::new(1)
		.with_values(vec![
			Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8)),
			Value::float64(1.5),
		])
		.with_fields(vec![
			RowShapeField::new(
				"quote",
				TypeConstraint::dictionary(MINTS, ValueType::Uint32, TypeSpec::bare(ValueType::Utf8)),
			),
			RowShapeField::of("price", ValueType::Float64),
		])
		.build();
	row_batch(&row).unwrap()
}

fn bound_answers(view: &impl ColumnsView) -> [Option<DictionaryId>; 3] {
	["quote", "price", "missing"].map(|name| view.dictionary_of(name).unwrap())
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
fn extern_c_columns_answer_exactly_like_in_process_columns() {
	// A guest loaded over extern-c must see the same dictionary as the in-process harness, otherwise tests lie.
	let batch = bound_batch();
	let change = Change::from_flow(
		OperatorId(1),
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(batch.rows().to_vec())],
		DateTime::default(),
	);
	let mut shapes =
		InputShapes::new(batch.layout().clone(), &HashMap::from([(MINTS, ValueType::Uint32)])).unwrap();
	let mut arena = Arena::new();
	let extern_c = arena.marshal_change(&change, &mut shapes).unwrap();
	// SAFETY: `extern_c` points into `arena`, which outlives every read below.
	let borrowed = unsafe { BorrowedChange::from_raw(&extern_c) }.unwrap();
	let columns = borrowed.diffs().next().expect("one diff").post();
	assert_eq!(bound_answers(&columns), [Some(MINTS), None, None]);
	assert_eq!(bound_answers(&columns), bound_answers(&InProcessColumnsView::from(&batch)));
}
