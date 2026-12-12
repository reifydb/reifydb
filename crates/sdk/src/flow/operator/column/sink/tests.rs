// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
	dictionary::DictionaryEntryId,
	row_number::RowNumber,
	value_type::{ValueType, interned::TypeRef},
};

use crate::{
	flow::operator::column::{operator::OperatorColumn, row::Row, sink::in_process::InProcessRowSink},
	row,
};

struct Picked {
	mint: DictionaryEntryId,
	quote: Option<DictionaryEntryId>,
}

row!(Picked {
	mint: DictionaryEntryId,
	quote: Option<DictionaryEntryId>
});

const MINT_IDS: ValueType = ValueType::dictionary_id_bare(ValueType::Utf8);

const DECLARED: &[OperatorColumn] = &[
	OperatorColumn {
		name: "mint",
		type_constraint: TypeConstraint::of(MINT_IDS),
		description: "",
		dictionary_of: None,
	},
	OperatorColumn {
		name: "quote",
		type_constraint: TypeConstraint::optional_of(MINT_IDS),
		description: "",
		dictionary_of: None,
	},
];

#[test]
fn an_emitted_dictionary_id_and_its_none_carry_the_declared_decoded_type() {
	// Without the declared type an emitted id or none would reach the sink as a bare id that cannot cast to utf8.
	let mut sink = InProcessRowSink::new(<Picked as Row>::COLUMNS, DECLARED, 1).unwrap();
	Picked {
		mint: DictionaryEntryId::U32(3),
		quote: None,
	}
	.encode_into(&mut sink)
	.unwrap();
	let rows = sink.finish(vec![RowNumber(1)], &[DateTime::from_millis(0)]).unwrap();
	let values = rows[0].overlay();
	assert_eq!(values[0], Value::DictionaryId(DictionaryEntryId::U32(3), TypeRef::UTF8));
	assert_eq!(values[0].get_type(), MINT_IDS);
	assert!(matches!(values[1], Value::None { .. }));
	assert_eq!(values[1].get_type(), MINT_IDS);
}

#[test]
fn a_dictionary_id_column_without_a_declared_output_type_is_refused() {
	// Guessing a decoded type for an undeclared id column would type its values wrong downstream.
	assert!(InProcessRowSink::new(<Picked as Row>::COLUMNS, &[], 1).is_err());
	let utf8 = [
		OperatorColumn {
			name: "mint",
			type_constraint: TypeConstraint::of(ValueType::Utf8),
			description: "",
			dictionary_of: None,
		},
		DECLARED[1].clone(),
	];
	assert!(InProcessRowSink::new(<Picked as Row>::COLUMNS, &utf8, 1).is_err());
}
