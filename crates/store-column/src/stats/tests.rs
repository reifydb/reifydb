// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::column_block::ColumnStats, value::stats::ValueRange};
use reifydb_value::value::{
	Value,
	dictionary::DictionaryEntryId,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use super::build_column_stats;
use crate::{
	native::{ColumnWriter, NativeColumn},
	session::new_session,
};

fn column(name: &str, field_type: FieldType, values: Vec<Value>) -> NativeColumn {
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(value).unwrap();
	}
	NativeColumn {
		name: name.to_string(),
		ty: field_type.value_type.clone(),
		field_type,
		array: writer.finish(),
	}
}

#[test]
fn block_stats_cover_every_ordered_column_and_skip_the_rest() {
	// A missing range loses pruning; a range on an unordered or all-none column would prune by nonsense.
	let optional = FieldType {
		optional: true,
		..FieldType::from(ValueType::Int64)
	};
	let columns = vec![
		column("k", FieldType::from(ValueType::Uint64), vec![Value::Uint64(30), Value::Uint64(10)]),
		column(
			"name",
			FieldType::from(ValueType::Utf8),
			vec![Value::Utf8("b".into()), Value::Utf8("a".into())],
		),
		column("flag", FieldType::from(ValueType::Bool), vec![Value::Bool(true), Value::Bool(false)]),
		column("gone", optional.clone(), vec![Value::none_of(ValueType::Int64); 2]),
		column("some", optional, vec![Value::none_of(ValueType::Int64), Value::Int64(-5)]),
	];
	let stats = build_column_stats(&columns, &new_session()).unwrap();
	let range = |min, max| ValueRange {
		min,
		max,
	};
	assert_eq!(
		stats,
		vec![
			ColumnStats {
				column: "k".into(),
				range: range(Value::Uint64(10), Value::Uint64(30)),
			},
			ColumnStats {
				column: "name".into(),
				range: range(Value::Utf8("a".into()), Value::Utf8("b".into())),
			},
			ColumnStats {
				column: "some".into(),
				range: range(Value::Int64(-5), Value::Int64(-5)),
			},
		]
	);
}

#[test]
fn a_dictionary_id_column_gets_no_stats() {
	// A sealed dictionary column holds ids, so a range over ids would prune a filter on the decoded text.
	let ty = ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8));
	let ids = vec![
		Value::dictionary_id(DictionaryEntryId::U32(9), TypeSpec::bare(ValueType::Utf8)),
		Value::dictionary_id(DictionaryEntryId::U32(1), TypeSpec::bare(ValueType::Utf8)),
	];
	let columns = vec![column("d", FieldType::from(ty), ids)];
	assert!(build_column_stats(&columns, &new_session()).unwrap().is_empty());
}
