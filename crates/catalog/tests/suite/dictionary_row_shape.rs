// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::{column::ColumnId, object::TableId},
		table::Table,
	},
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint},
	dictionary::DictionaryId,
	identity::IdentityId,
	value_type::ValueType,
};

fn dictionary_column(id: u64, name: &str, constraint: TypeConstraint, dictionary_id: DictionaryId) -> Column {
	Column {
		id: ColumnId(id),
		name: name.to_string(),
		constraint,
		properties: vec![],
		index: ColumnIndex(id as u8),
		auto_increment: false,
		dictionary_id: Some(dictionary_id),
	}
}

#[test]
fn an_optional_dictionary_column_has_an_optional_row_shape() {
	// A none dictionary cell is stored with its defined bit off, so an optional column's shape field must stay
	// optional.
	let t = TestEngine::new();
	let catalog = t.catalog();
	t.admin("CREATE NAMESPACE dict_shape");
	t.admin("CREATE DICTIONARY dict_shape::d FOR utf8 AS uint16");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let ns_id =
		catalog.find_namespace_by_name(&mut Transaction::Admin(&mut txn), "dict_shape").unwrap().unwrap().id();
	let dict = catalog.find_dictionary_by_name(&mut Transaction::Admin(&mut txn), ns_id, "d").unwrap().unwrap();

	let table = Table {
		id: TableId::persistent(9_999),
		namespace: ns_id,
		name: "t".to_string(),
		columns: vec![
			dictionary_column(0, "optional", TypeConstraint::optional_of(ValueType::Utf8), dict.id),
			dictionary_column(1, "bare", TypeConstraint::of(ValueType::Utf8), dict.id),
		],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	};

	let shape = catalog.get_or_create_table_shape(&mut Transaction::Admin(&mut txn), &table).unwrap();

	let fields = shape.fields();
	let dictionary = Some(Constraint::Dictionary(dict.id, ValueType::Uint16));
	assert_eq!(fields[0].constraint.constraint(), &dictionary);
	assert!(fields[0].constraint.is_optional());
	assert_eq!(fields[1].constraint.constraint(), &dictionary);
	assert!(!fields[1].constraint.is_optional());
}
