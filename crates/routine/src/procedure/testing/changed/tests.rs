// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::change::Diff;
use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::{MutationEntry, build_output_columns};

#[test]
fn a_delete_types_its_new_columns_from_the_layout_not_from_its_none_cells() {
	// A delete has no new row; typing new_ from its values gives Any, so no compare binds.
	let layout = layout_of(&[("id", TypeSpec::bare(ValueType::Int32))]);
	let pre = rows_of(&layout, vec![vec![("id", Value::Int32(1))]]);
	let entry = MutationEntry {
		target: "test::t".to_string(),
		layout,
		diff: Diff::remove(pre),
	};

	let output = build_output_columns(&[entry]).unwrap();

	let typed = |name: &str| output.columns.iter().find(|(column, _)| column == name).map(|(_, spec)| spec.clone());
	assert_eq!(typed("old_id"), Some(TypeSpec::optional(ValueType::Int32)));
	assert_eq!(typed("new_id"), Some(TypeSpec::optional(ValueType::Int32)));
}
