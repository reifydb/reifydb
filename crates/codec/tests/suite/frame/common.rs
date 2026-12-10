// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(dead_code)]

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	frame::{Frame, decode::decode_frames, encode::encode_frames, format::Encoding, options::EncodeOptions},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_flow::rows::{row_values, typed_columns};
use reifydb_value::value::{
	Value,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

pub type ColumnData = (FieldType, Vec<Value>);

pub struct ColumnRead {
	value_type: ValueType,
	values: Vec<Value>,
}

impl ColumnRead {
	pub fn len(&self) -> usize {
		self.values.len()
	}

	pub fn get_type(&self) -> ValueType {
		self.value_type.clone()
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
	let value_type = field_type.value_type.clone().expect("an optional column needs a value type");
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
			value_type: Some(ValueType::Option(Box::new(value_type))),
			..field_type
		},
		values,
	)
}

pub fn frame_of(columns: Vec<(&str, ColumnData)>) -> Frame {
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
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

pub fn frame_without_columns() -> Frame {
	frame_of(vec![])
}

pub fn with_system(frame: Frame, column: SystemColumn, values: Vec<Value>) -> Frame {
	let holds_nones = values.iter().any(|value| matches!(value, Value::None { .. }));
	let field_type = FieldType {
		value_type: Some(match holds_nones {
			true => ValueType::Option(Box::new(column.ty())),
			false => column.ty(),
		}),
		..FieldType::default()
	};
	let rank = |system: SystemColumn| SystemColumn::ALL.iter().position(|other| *other == system);
	let mut fields: Vec<(String, FieldType)> =
		frame.layout.columns().iter().map(|other| (other.name.clone(), other.field_type.clone())).collect();
	let mut rows: Vec<Vec<Value>> =
		frame.rows.iter().map(|row| frame.layout.values(row).into_iter().collect()).collect();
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
	Frame {
		layout: Arc::new(RowLayout::overlay(fields).expect("valid layout")),
		rows: rows.into_iter().map(|values| Row::new(SmallVec::new(), values.into_iter().collect())).collect(),
		op: frame.op,
	}
}

pub fn columns(frame: &Frame) -> Vec<(String, ColumnRead)> {
	let mut columns: Vec<(String, ColumnRead)> = typed_columns(&frame.layout, &frame.rows)
		.into_iter()
		.map(|(name, value_type, values)| {
			(
				name,
				ColumnRead {
					value_type,
					values,
				},
			)
		})
		.collect();
	for system in SystemColumn::ALL {
		if frame.layout.position(system.name()).is_none() {
			continue;
		}
		let values = row_values(&frame.layout, &frame.rows, system.name());
		let holds_nones = values.iter().any(|value| matches!(value, Value::None { .. }));
		if !frame.rows.is_empty() && values.iter().all(|value| matches!(value, Value::None { .. })) {
			continue;
		}
		let value_type = match holds_nones {
			true => ValueType::Option(Box::new(system.ty())),
			false => system.ty(),
		};
		columns.push((
			system.name().to_string(),
			ColumnRead {
				value_type,
				values,
			},
		));
	}
	columns
}

pub fn view_at(frame: &Frame, index: usize) -> ColumnRead {
	columns(frame).into_iter().nth(index).map(|(_, column)| column).expect("valid column")
}

pub fn assert_col_data_eq(a: &ColumnRead, b: &ColumnRead) {
	assert_eq!(a.len(), b.len(), "column length mismatch");
	assert_eq!(a.get_type(), b.get_type(), "column type mismatch");
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "mismatch at index {}: {:?} != {:?}", i, va, vb);
	}
}

pub fn assert_frame_eq(a: &Frame, b: &Frame) {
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
	let frame = frame_of(vec![(name, data)]);
	let encoded = encode_frames(from_ref(&frame), options).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_frame_eq(&frame, &decoded[0]);
}

/// Encode a column and assert it compresses to fewer bytes than plain encoding.
pub fn assert_compresses_well(name: &str, data: ColumnData) {
	let frame = frame_of(vec![(name, data)]);
	let compressed = encode_frames(from_ref(&frame), &EncodeOptions::default()).expect("encode failed");
	let plain = encode_frames(&[frame], &EncodeOptions::none()).expect("encode failed");
	assert!(
		compressed.len() < plain.len(),
		"expected compression benefit: compressed={} >= plain={}",
		compressed.len(),
		plain.len()
	);
}

pub fn assert_forced_round_trip_beats_plain(name: &str, data: ColumnData, encoding: Encoding) {
	let frame = frame_of(vec![(name, data)]);
	let forced = encode_frames(from_ref(&frame), &EncodeOptions::forced(encoding)).expect("encode failed");
	let plain = encode_frames(from_ref(&frame), &EncodeOptions::none()).expect("encode failed");
	assert!(
		forced.len() < plain.len(),
		"expected {:?} to beat plain: forced={} >= plain={}",
		encoding,
		forced.len(),
		plain.len()
	);
	let decoded = decode_frames(&forced).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_frame_eq(&frame, &decoded[0]);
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
			$crate::frame::common::round_trip_column("test", make($typical));
		}

		#[test]
		fn empty_column() {
			$crate::frame::common::round_trip_column("test", make(vec![]));
		}

		#[test]
		fn single_element() {
			$crate::frame::common::round_trip_column("test", make(vec![$single]));
		}

		#[test]
		fn boundary_values() {
			$crate::frame::common::round_trip_column("test", make($boundary));
		}

		#[test]
		fn option_round_trip() {
			let values = $typical;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn option_all_nones() {
			let values = $typical;
			let len = values.len();
			let defined = vec![false; len];
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn option_all_present() {
			let values = $typical;
			let len = values.len();
			let defined = vec![true; len];
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn compression_none_round_trip() {
			$crate::frame::common::round_trip_column_with(
				"test",
				make($typical),
				&reifydb_codec::frame::options::EncodeOptions::none(),
			);
		}
	};
}

#[macro_export]
macro_rules! dict_tests {
	(low_cardinality: $low:expr, high_cardinality: $high:expr $(,)?) => {
		#[test]
		fn low_cardinality_round_trip() {
			$crate::frame::common::round_trip_column("test", make($low));
		}

		#[test]
		fn low_cardinality_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($low));
		}

		#[test]
		fn high_cardinality_round_trip() {
			$crate::frame::common::round_trip_column("test", make($high));
		}

		#[test]
		fn option_low_cardinality_round_trip() {
			let values = $low;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 3 != 0).collect();
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn single_value_repeated() {
			let values = $low;
			let first = values[0].clone();
			let repeated = vec![first; 100];
			$crate::frame::common::round_trip_column("test", make(repeated));
		}

		#[test]
		fn empty_column() {
			$crate::frame::common::round_trip_column("test", make(vec![]));
		}
	};
}

#[macro_export]
macro_rules! rle_tests {
	(repeated: $repeated:expr, unique: $unique:expr $(,)?) => {
		#[test]
		fn repeated_values_round_trip() {
			$crate::frame::common::round_trip_column("test", make($repeated));
		}

		#[test]
		fn repeated_values_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($repeated));
		}

		#[test]
		fn unique_values_round_trip() {
			$crate::frame::common::round_trip_column("test", make($unique));
		}

		#[test]
		fn option_repeated_round_trip() {
			let values = $repeated;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}

		#[test]
		fn single_run_round_trip() {
			let values = $repeated;
			let first = values[0].clone();
			let single_run = vec![first; 200];
			$crate::frame::common::round_trip_column("test", make(single_run));
		}
	};
}

#[macro_export]
macro_rules! delta_tests {
	(ascending: $asc:expr, descending: $desc:expr, unsorted: $unsorted:expr $(,)?) => {
		#[test]
		fn ascending_round_trip() {
			$crate::frame::common::round_trip_column("test", make($asc));
		}

		#[test]
		fn ascending_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($asc));
		}

		#[test]
		fn descending_round_trip() {
			$crate::frame::common::round_trip_column("test", make($desc));
		}

		#[test]
		fn descending_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($desc));
		}

		#[test]
		fn unsorted_round_trip() {
			$crate::frame::common::round_trip_column("test", make($unsorted));
		}

		#[test]
		fn option_ascending_round_trip() {
			let values = $asc;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}
	};
}

/// Checks that undefined rows survive the round trip as `none` still carrying their inner type,
/// not as a bare `none` or a defaulted value.
pub fn assert_option_round_trip(col: ColumnData, expected_inner_type: ValueType, expected_defined: &[bool]) {
	let frame = frame_of(vec![("test", col)]);
	let encoded = encode_frames(from_ref(&frame), &EncodeOptions::default()).expect("encode failed");
	let decoded_frames = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded_frames.len(), 1, "expected one frame");

	let col = view_at(&frame, 0);
	let decoded_col = view_at(&decoded_frames[0], 0);
	let expected_type = match expected_inner_type {
		ValueType::Any => ValueType::Any,
		ref inner => ValueType::Option(Box::new(inner.clone())),
	};
	assert_eq!(
		decoded_col.get_type(),
		expected_type,
		"decoded column type should be Option(inner), or Any for Any"
	);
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
				$crate::frame::common::optional(make($values), &$defined)
			};
		}

		#[test]
		fn all_defined() {
			let values = $values;
			let defined = vec![true; values.len()];
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn all_none() {
			let values = $values;
			let defined = vec![false; values.len()];
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn first_none() {
			let values = $values;
			assert!(values.len() >= 2, "nones_tests: values must have at least 2 elements");
			let mut defined = vec![true; values.len()];
			defined[0] = false;
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn last_none() {
			let values = $values;
			assert!(values.len() >= 2, "nones_tests: values must have at least 2 elements");
			let mut defined = vec![true; values.len()];
			*defined.last_mut().unwrap() = false;
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn alternating_from_none() {
			let values = $values;
			let defined: Vec<bool> = (0..values.len()).map(|i| i % 2 == 1).collect();
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn alternating_from_defined() {
			let values = $values;
			let defined: Vec<bool> = (0..values.len()).map(|i| i % 2 == 0).collect();
			$crate::frame::common::assert_option_round_trip(__opt_col!(defined), $inner_type, &defined);
		}

		#[test]
		fn single_defined() {
			let defined = vec![true];
			let col = {
				let mut v = $values;
				v.truncate(1);
				assert_eq!(v.len(), 1);
				$crate::frame::common::optional(make(v), &defined)
			};
			$crate::frame::common::assert_option_round_trip(col, $inner_type, &defined);
		}

		#[test]
		fn single_none() {
			let defined = vec![false];
			let col = {
				let mut v = $values;
				v.truncate(1);
				assert_eq!(v.len(), 1);
				$crate::frame::common::optional(make(v), &defined)
			};
			$crate::frame::common::assert_option_round_trip(col, $inner_type, &defined);
		}

		#[test]
		fn round_trip_no_compression() {
			let values = $values;
			let defined = vec![true; values.len()];
			let col = __opt_col!(defined);
			let frame = $crate::frame::common::frame_of(vec![("test", col)]);
			let encoded = reifydb_codec::frame::encode::encode_frames(
				std::slice::from_ref(&frame),
				&reifydb_codec::frame::options::EncodeOptions::none(),
			)
			.expect("encode failed");
			let decoded = reifydb_codec::frame::decode::decode_frames(&encoded).expect("decode failed");
			$crate::frame::common::assert_frame_eq(&frame, &decoded[0]);
		}
	};
}

#[macro_export]
macro_rules! delta_rle_tests {
	(constant_stride: $cs:expr, descending_stride: $ds:expr $(,)?) => {
		#[test]
		fn constant_stride_round_trip() {
			$crate::frame::common::round_trip_column("test", make($cs));
		}

		#[test]
		fn constant_stride_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($cs));
		}

		#[test]
		fn descending_stride_round_trip() {
			$crate::frame::common::round_trip_column("test", make($ds));
		}

		#[test]
		fn descending_stride_compresses() {
			$crate::frame::common::assert_compresses_well("test", make($ds));
		}

		#[test]
		fn option_constant_stride_round_trip() {
			let values = $cs;
			let len = values.len();
			let defined: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
			$crate::frame::common::round_trip_column(
				"test",
				$crate::frame::common::optional(make(values), &defined),
			);
		}
	};
}
