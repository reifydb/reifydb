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
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		change::BorrowedChange,
		extern_c::binding::{arena::Arena, marshal::InputShapes, view::ExternCChangeView},
		view::{
			ChangeView, ColumnsView, DiffView, RowView,
			in_process::{DictionaryValues, InProcessChangeView},
		},
	},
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
			Value::dictionary_id(DictionaryEntryId::U32(4), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8)),
		])
		.with_fields(vec![
			RowShapeField::new(
				"known",
				TypeConstraint::dictionary(MINTS, ValueType::Uint32, TypeSpec::bare(ValueType::Utf8)),
			),
			RowShapeField::new(
				"orphan",
				TypeConstraint::dictionary(MINTS, ValueType::Uint32, TypeSpec::bare(ValueType::Utf8)),
			),
		])
		.build();
	row_batch(&row).unwrap()
}

fn dictionary() -> Vec<[DictionaryValues; 2]> {
	let entries = HashMap::from([(DictionaryEntryId::U32(4), Value::utf8("btc"))]);
	let post = HashMap::from([(0, entries.clone()), (1, entries)]);
	vec![[HashMap::new(), post]]
}

fn insert(batch: &LaidRows) -> Change {
	Change::from_flow(
		OperatorId(1),
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(batch.rows().to_vec())],
		DateTime::default(),
	)
}

fn assert_orphan_is_internal(view: &impl ChangeView) {
	let diff = view.diff(0).expect("one diff");
	let columns = diff.post().expect("insert has a post side");
	let row = columns.row(0).expect("one row");
	assert_eq!(row.utf8("known").unwrap(), Some("btc"));
	assert!(row.is_defined("known").unwrap());
	assert!(matches!(row.utf8("orphan"), Err(SdkError::Engine(_))));
	assert!(matches!(row.is_defined("orphan"), Err(SdkError::Engine(_))));
	assert_eq!(row.dictionary_id("orphan").unwrap(), Some(DictionaryEntryId::U32(3)));
}

#[test]
fn an_extern_c_view_read_of_an_id_with_no_entry_is_an_internal_error() {
	// A defined id with no entry must never read as none, otherwise a lost entry silently drops the value.
	let batch = batch();
	let change = insert(&batch);
	let id_types = HashMap::from([(MINTS, ValueType::Uint32)]);
	let mut shapes = InputShapes::new(batch.layout().clone(), &id_types).unwrap();
	let mut arena = Arena::new();
	let extern_c = arena.marshal_change(&change, &mut shapes).unwrap();
	// SAFETY: `extern_c` points into `arena`, which outlives every read below.
	let borrowed = unsafe { BorrowedChange::from_raw(&extern_c) }.unwrap();
	let dictionary = dictionary();
	assert_orphan_is_internal(&ExternCChangeView::new(borrowed, &dictionary));
}

#[test]
fn an_in_process_view_read_of_an_id_with_no_entry_is_an_internal_error() {
	// A defined id with no entry must never read as none, otherwise a lost entry silently drops the value.
	let batch = batch();
	let change = insert(&batch);
	let dictionary = dictionary();
	assert_orphan_is_internal(&InProcessChangeView::new(&change, batch.layout(), &dictionary).unwrap());
}
