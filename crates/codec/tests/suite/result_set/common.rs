// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(dead_code)]

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, format::Encoding,
		options::EncodeOptions, rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_core::rows::{row_values, typed_columns};
use reifydb_value::value::{
	Value,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

pub type ColumnData = (FieldType, Vec<Value>);

pub struct ColumnRead {
	value_type: ValueType,
	optional: bool,
	values: Vec<Value>,
}

impl ColumnRead {
	pub fn len(&self) -> usize {
		self.values.len()
	}

	pub fn get_type(&self) -> ValueType {
		self.value_type.clone()
	}

	pub fn is_optional(&self) -> bool {
		self.optional
	}

	pub fn get_value(&self, index: usize) -> Value {
		self.values[index].clone()
	}

	pub fn is_defined(&self, index: usize) -> bool {
		index < self.values.len() && !matches!(self.values[index], Value::None { .. })
	}
}

pub fn data(value_type: ValueType, values: impl IntoIterator<Item = Value>) -> ColumnData {
	(FieldType::from(value_type), values.into_iter().collect())
}

pub fn optional((field_type, values): ColumnData, defined: &[bool]) -> ColumnData {
	let value_type = field_type.value_type.clone();
	assert_eq!(values.len(), defined.len(), "nulls fit the column");
	let values = values
		.into_iter()
		.zip(defined)
		.map(|(value, defined)| match defined {
			true => value,
			false => Value::None {
				inner: value_type.clone(),
			},
		})
		.collect();
	(
		FieldType {
			optional: true,
			..field_type
		},
		values,
	)
}

pub fn result_set_of(columns: Vec<(&str, ColumnData)>) -> ResultSet {
	let len = columns.first().map_or(0, |(_, (_, values))| values.len());
	let layout = RowLayout::overlay(
		columns.iter().map(|(name, (field_type, _))| (name.to_string(), field_type.clone())),
	)
	.expect("valid layout");
	let rows = (0..len)
		.map(|row| {
			Row::new(SmallVec::new(), columns.iter().map(|(_, (_, values))| values[row].clone()).collect())
		})
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

pub fn result_set_without_columns() -> ResultSet {
	result_set_of(vec![])
}

pub fn with_system(result_set: ResultSet, column: SystemColumn, values: Vec<Value>) -> ResultSet {
	let holds_nones = values.iter().any(|value| matches!(value, Value::None { .. }));
	let field_type = FieldType {
		value_type: column.ty(),
		optional: holds_nones,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	};
	let rank = |system: SystemColumn| SystemColumn::ALL.iter().position(|other| *other == system);
	let mut fields: Vec<(String, FieldType)> = result_set
		.layout
		.columns()
		.iter()
		.map(|other| (other.name.clone(), other.field_type.clone()))
		.collect();
	let mut rows: Vec<Vec<Value>> =
		result_set.rows.iter().map(|row| result_set.layout.values(row).into_iter().collect()).collect();
	if fields.is_empty() && rows.is_empty() {
		rows = values.iter().map(|_| Vec::new()).collect();
	}
	assert_eq!(rows.len(), values.len(), "system column fits the batch");
	match fields.iter().position(|(name, _)| name == column.name()) {
		Some(index) => {
			fields[index] = (column.name().to_string(), field_type);
			for (row, value) in rows.iter_mut().zip(values) {
				row[index] = value;
			}
		}
		None => {
			let index = fields
				.iter()
				.position(|(name, _)| {
					SystemColumn::from_name(name).is_some_and(|other| rank(other) > rank(column))
				})
				.unwrap_or(fields.len());
			fields.insert(index, (column.name().to_string(), field_type));
			for (row, value) in rows.iter_mut().zip(values) {
				row.insert(index, value);
			}
		}
	}
	ResultSet {
		layout: Arc::new(RowLayout::overlay(fields).expect("valid layout")),
		rows: Rows::new(
			rows.into_iter()
				.map(|values| Row::new(SmallVec::new(), values.into_iter().collect()))
				.collect(),
		),
		op: result_set.op,
	}
}

pub fn columns(result_set: &ResultSet) -> Vec<(String, ColumnRead)> {
	let mut columns: Vec<(String, ColumnRead)> = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.map(|(name, field_type, values)| {
			(
				name,
				ColumnRead {
					value_type: field_type.value_type,
					optional: field_type.optional,
					values,
				},
			)
		})
		.collect();
	for system in SystemColumn::ALL {
		if result_set.layout.position(system.name()).is_none() {
			continue;
		}
		let values = row_values(&result_set.layout, &result_set.rows, system.name());
		let holds_nones = values.iter().any(|value| matches!(value, Value::None { .. }));
		if !result_set.rows.is_empty() && values.iter().all(|value| matches!(value, Value::None { .. })) {
			continue;
		}
		columns.push((
			system.name().to_string(),
			ColumnRead {
				value_type: system.ty(),
				optional: holds_nones,
				values,
			},
		));
	}
	columns
}

pub fn view_at(result_set: &ResultSet, index: usize) -> ColumnRead {
	columns(result_set).into_iter().nth(index).map(|(_, column)| column).expect("valid column")
}

pub fn assert_col_data_eq(a: &ColumnRead, b: &ColumnRead) {
	assert_eq!(a.len(), b.len(), "column length mismatch");
	assert_eq!(a.get_type(), b.get_type(), "column type mismatch");
	assert_eq!(a.is_optional(), b.is_optional(), "column optional mismatch");
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "mismatch at index {}: {:?} != {:?}", i, va, vb);
	}
}

pub fn assert_result_set_eq(a: &ResultSet, b: &ResultSet) {
	assert_eq!(a.rows.len(), b.rows.len());
	let (columns_a, columns_b) = (columns(a), columns(b));
	assert_eq!(columns_a.len(), columns_b.len());
	for ((name_a, column_a), (name_b, column_b)) in columns_a.iter().zip(&columns_b) {
		assert_eq!(name_a, name_b);
		assert_col_data_eq(column_a, column_b);
	}
}

pub fn round_trip_column(name: &str, data: ColumnData) {
	round_trip_column_with(name, data, &EncodeOptions::default());
}

pub fn round_trip_column_with(name: &str, data: ColumnData, options: &EncodeOptions) {
	let result_set = result_set_of(vec![(name, data)]);
	let encoded = encode_result_sets(from_ref(&result_set), options).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_result_set_eq(&result_set, &decoded[0]);
}

/// Encode a column and assert it compresses to fewer bytes than plain encoding.
pub fn assert_compresses_well(name: &str, data: ColumnData) {
	let result_set = result_set_of(vec![(name, data)]);
	let compressed = encode_result_sets(from_ref(&result_set), &EncodeOptions::default()).expect("encode failed");
	let plain = encode_result_sets(&[result_set], &EncodeOptions::none()).expect("encode failed");
	assert!(
		compressed.len() < plain.len(),
		"expected compression benefit: compressed={} >= plain={}",
		compressed.len(),
		plain.len()
	);
}

pub fn assert_forced_round_trip_beats_plain(name: &str, data: ColumnData, encoding: Encoding) {
	let result_set = result_set_of(vec![(name, data)]);
	let forced =
		encode_result_sets(from_ref(&result_set), &EncodeOptions::forced(encoding)).expect("encode failed");
	let plain = encode_result_sets(from_ref(&result_set), &EncodeOptions::none()).expect("encode failed");
	assert!(
		forced.len() < plain.len(),
		"expected {:?} to beat plain: forced={} >= plain={}",
		encoding,
		forced.len(),
		plain.len()
	);
	let decoded = decode_result_sets(&forced).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_result_set_eq(&result_set, &decoded[0]);
}

// The generation macros below use fully-qualified paths throughout, so they cannot collide with
// the type-specific imports in each test file that expands them.

/// The calling module must define `fn make(Vec<T>) -> ColumnData` and have
/// `ColumnData` in scope.
#[macro_export]
macro_rules! plain_tests {
	(typical: $typical:expr, boundary: $boundary:expr, single: $single:expr $(,)?) => {
		#[test]
		fn round_trip() {
			$crate::result_set::common::round_trip_column("test", make($typical));
		}

		#[test]
		fn empty_column() {
			$crate::result_set::common::round_trip_column("test", make(vec![]));
		}

		#[test]
		fn single_element() {
			$crate::result_set::common::round_trip_column("test", make(vec![$single]));
		}

		#[test]
		fn boundary_values() {
			$crate::result_set::common::round_trip_column("test", make($boundary));
		}

		#[test]
		fn option_round_trip() {
			let values = $typical;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn option_all_nones() {
			let values = $typical;
			let len = values.len();
			let defined = vec![false; len];
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn option_all_present() {
			let values = $typical;
			let len = values.len();
			let defined = vec![true; len];
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn compression_none_round_trip() {
			$crate::result_set::common::round_trip_column_with(
				"test",
				make($typical),
				&reifydb_codec::result_set::options::EncodeOptions::none(),
			);
		}
	};
}

#[macro_export]
macro_rules! dict_tests {
	(low_cardinality: $low:expr, high_cardinality: $high:expr $(,)?) => {
		#[test]
		fn low_cardinality_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($low));
		}

		#[test]
		fn low_cardinality_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($low));
		}

		#[test]
		fn high_cardinality_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($high));
		}

		#[test]
		fn option_low_cardinality_round_trip() {
			let values = $low;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 3 != 0).collect();
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn single_value_repeated() {
			let values = $low;
			let first = values[0].clone();
			let repeated = vec![first; 100];
			$crate::result_set::common::round_trip_column("test", make(repeated));
		}

		#[test]
		fn empty_column() {
			$crate::result_set::common::round_trip_column("test", make(vec![]));
		}
	};
}

#[macro_export]
macro_rules! rle_tests {
	(repeated: $repeated:expr, unique: $unique:expr $(,)?) => {
		#[test]
		fn repeated_values_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($repeated));
		}

		#[test]
		fn repeated_values_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($repeated));
		}

		#[test]
		fn unique_values_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($unique));
		}

		#[test]
		fn option_repeated_round_trip() {
			let values = $repeated;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn single_run_round_trip() {
			let values = $repeated;
			let first = values[0].clone();
			let single_run = vec![first; 200];
			$crate::result_set::common::round_trip_column("test", make(single_run));
		}
	};
}

#[macro_export]
macro_rules! delta_tests {
	(ascending: $asc:expr, descending: $desc:expr, unsorted: $unsorted:expr $(,)?) => {
		#[test]
		fn ascending_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($asc));
		}

		#[test]
		fn ascending_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($asc));
		}

		#[test]
		fn descending_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($desc));
		}

		#[test]
		fn descending_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($desc));
		}

		#[test]
		fn unsorted_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($unsorted));
		}

		#[test]
		fn option_ascending_round_trip() {
			let values = $asc;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}
	};
}

/// Checks that undefined rows survive the round trip as `none` still carrying their inner type,
/// not as a bare `none` or a defaulted value.
pub fn assert_option_round_trip(col: ColumnData, expected_inner_type: ValueType, expected_defined: &[bool]) {
	let result_set = result_set_of(vec![("test", col)]);
	let encoded = encode_result_sets(from_ref(&result_set), &EncodeOptions::default()).expect("encode failed");
	let decoded_result_sets = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded_result_sets.len(), 1, "expected one result set");

	let col = view_at(&result_set, 0);
	let decoded_col = view_at(&decoded_result_sets[0], 0);
	assert_eq!(decoded_col.get_type(), expected_inner_type, "decoded column type should be the bare inner type");
	assert!(decoded_col.is_optional(), "decoded column should be optional");
	assert_eq!(decoded_col.len(), expected_defined.len(), "length mismatch");

	for (i, &is_def) in expected_defined.iter().enumerate() {
		assert_eq!(decoded_col.is_defined(i), is_def, "is_defined mismatch at {}", i);

		let actual = decoded_col.get_value(i);
		if is_def {
			let original = col.get_value(i);
			assert_eq!(
				actual, original,
				"defined value mismatch at {}: got {:?}, expected {:?}",
				i, actual, original
			);
			assert!(!matches!(actual, Value::None { .. }), "expected a defined value at {}, got None", i);
		} else {
			match &actual {
				Value::None {
					inner,
				} => assert_eq!(
					*inner, expected_inner_type,
					"None inner_type mismatch at {}: got {:?}, expected {:?}",
					i, inner, expected_inner_type
				),
				other => panic!("expected Value::None at {}, got {:?}", i, other),
			}
		}
	}
}

/// The calling module must define `fn make(Vec<T>) -> ColumnData`; the inner `ValueType`
/// arrives through the `inner_type` argument.
#[macro_export]
macro_rules! nones_tests {
	(values: $values:expr, inner_type: $inner_type:expr $(,)?) => {
		macro_rules! __opt_col {
			($defined:expr) => {
				$crate::result_set::common::optional(make($values), &$defined)
			};
		}

		#[test]
		fn all_defined() {
			let values = $values;
			let defined = vec![true; values.len()];
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn all_none() {
			let values = $values;
			let defined = vec![false; values.len()];
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn first_none() {
			let values = $values;
			assert!(values.len() >= 2, "nones_tests: values must have at least 2 elements");
			let mut defined = vec![true; values.len()];
			defined[0] = false;
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn last_none() {
			let values = $values;
			assert!(values.len() >= 2, "nones_tests: values must have at least 2 elements");
			let mut defined = vec![true; values.len()];
			*defined.last_mut().unwrap() = false;
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn alternating_from_none() {
			let values = $values;
			let defined: Vec<bool> = (0..values.len()).map(|i| i % 2 == 1).collect();
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn alternating_from_defined() {
			let values = $values;
			let defined: Vec<bool> = (0..values.len()).map(|i| i % 2 == 0).collect();
			$crate::result_set::common::assert_option_round_trip(
				__opt_col!(defined),
				$inner_type,
				&defined,
			);
		}

		#[test]
		fn single_defined() {
			let defined = vec![true];
			let col = {
				let mut v = $values;
				v.truncate(1);
				assert_eq!(v.len(), 1);
				$crate::result_set::common::optional(make(v), &defined)
			};
			$crate::result_set::common::assert_option_round_trip(col, $inner_type, &defined);
		}

		#[test]
		fn single_none() {
			let defined = vec![false];
			let col = {
				let mut v = $values;
				v.truncate(1);
				assert_eq!(v.len(), 1);
				$crate::result_set::common::optional(make(v), &defined)
			};
			$crate::result_set::common::assert_option_round_trip(col, $inner_type, &defined);
		}

		#[test]
		fn round_trip_no_compression() {
			let values = $values;
			let defined = vec![true; values.len()];
			let col = __opt_col!(defined);
			let result_set = $crate::result_set::common::result_set_of(vec![("test", col)]);
			let encoded = reifydb_codec::result_set::encode::encode_result_sets(
				std::slice::from_ref(&result_set),
				&reifydb_codec::result_set::options::EncodeOptions::none(),
			)
			.expect("encode failed");
			let decoded =
				reifydb_codec::result_set::decode::decode_result_sets(&encoded).expect("decode failed");
			$crate::result_set::common::assert_result_set_eq(&result_set, &decoded[0]);
		}
	};
}

#[macro_export]
macro_rules! delta_rle_tests {
	(constant_stride: $cs:expr, descending_stride: $ds:expr $(,)?) => {
		#[test]
		fn constant_stride_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($cs));
		}

		#[test]
		fn constant_stride_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($cs));
		}

		#[test]
		fn descending_stride_round_trip() {
			$crate::result_set::common::round_trip_column("test", make($ds));
		}

		#[test]
		fn descending_stride_compresses() {
			$crate::result_set::common::assert_compresses_well("test", make($ds));
		}

		#[test]
		fn option_constant_stride_round_trip() {
			let values = $cs;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::result_set::common::round_trip_column(
				"test",
				$crate::result_set::common::optional(make(values), &defined),
			);
		}
	};
}
