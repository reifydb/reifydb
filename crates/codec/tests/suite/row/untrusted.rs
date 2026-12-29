// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::DecodeError,
	row::{
		bytes::RowBuilder,
		shape::{RowFamily, RowShape, RowShapeField},
	},
	value::encode_value,
};
use reifydb_value::value::{
	Value,
	constraint::{Constraint, TypeConstraint, precision::Precision, scale::Scale},
	dictionary::DictionaryId,
	digest::Digest,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn pod(field: RowShapeField) -> RowShape {
	RowShape::new(RowFamily::Pod, vec![field])
}

fn relayout(field: RowShapeField, change: impl FnOnce(&mut RowShapeField)) -> Result<RowShape, DecodeError> {
	let mut fields = pod(field).fields().to_vec();
	change(&mut fields[0]);
	RowShape::from_untrusted_layout(RowFamily::Pod, fields)
}

fn is_accepted(value_type: ValueType, cell: &[u8], dynamic: &[u8]) -> bool {
	let shape = pod(RowShapeField::of("a", value_type));
	let mut row = vec![1];
	row.extend(cell);
	row.extend(dynamic);
	shape.check_untrusted_row(&row).is_ok()
}

fn reference(offset: u32, length: u32) -> Vec<u8> {
	[offset.to_le_bytes(), length.to_le_bytes()].concat()
}

#[test]
fn a_layout_the_engine_built_is_accepted() {
	let fields = vec![
		RowShapeField::of("a", ValueType::Utf8),
		RowShapeField::optional_of("b", ValueType::Int128),
		RowShapeField::new(
			"c",
			TypeConstraint::dictionary(DictionaryId(1), ValueType::Uint8, TypeSpec::bare(ValueType::Utf8)),
		),
	];
	for family in (0..=u8::MAX).filter_map(RowFamily::from_u8) {
		let built = RowShape::new(family, fields.clone());
		assert_eq!(RowShape::from_untrusted_layout(family, built.fields().to_vec()), Ok(built));
		let empty = RowShape::new(family, Vec::new());
		assert_eq!(RowShape::from_untrusted_layout(family, Vec::new()), Ok(empty));
	}
}

#[test]
fn a_field_that_overlaps_the_header_or_leaves_the_row_is_refused() {
	let field = || RowShapeField::of("a", ValueType::Int32);
	assert!(relayout(field(), |field| field.offset = 0).is_err(), "it would read the defined bits as a value");
	assert!(relayout(field(), |field| field.offset = u32::MAX).is_err());
	let overflow = relayout(field(), |field| field.offset = u32::MAX - 3).unwrap_err().to_string();
	assert!(overflow.contains("ends past what a row can hold"), "{overflow}");
	let mut fields = RowShape::new(RowFamily::Pod, vec![field(), field()]).fields().to_vec();
	fields.swap(0, 1);
	let swapped = RowShape::from_untrusted_layout(RowFamily::Pod, fields).unwrap_err().to_string();
	assert!(swapped.contains("outside 1..5"), "the last field sets the static size: {swapped}");
}

#[test]
fn a_field_narrower_than_its_type_is_refused() {
	for value_type in [ValueType::Int32, ValueType::Utf8, ValueType::Uuid4, ValueType::Uint128] {
		let narrow = relayout(RowShapeField::of("a", value_type.clone()), |field| field.size -= 1);
		let text = narrow.unwrap_err().to_string();
		assert!(text.contains("bytes wide, its type needs"), "{value_type}: {text}");
	}
}

#[test]
fn a_type_no_row_can_store_is_refused() {
	// the value reader is unreachable for these, so they must never get that far
	let types = [
		ValueType::list_of(ValueType::Int8),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int8)]),
		ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int8))]),
		ValueType::enum_named("color"),
	];
	for value_type in types {
		let text = relayout(RowShapeField::of("a", value_type.clone()), |_| {}).unwrap_err().to_string();
		assert!(text.contains("cannot be stored in a row"), "{value_type}: {text}");
	}
	let decoded = ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8));
	let constraint = Constraint::Dictionary(DictionaryId(1), ValueType::Utf8);
	let field = RowShapeField::new("a", TypeConstraint::with_constraint(decoded, constraint));
	assert!(relayout(field, |_| {}).is_err(), "a dictionary id is always an unsigned number");
}

#[test]
fn a_short_row_is_refused_before_any_field_is_read() {
	let shape = pod(RowShapeField::of("a", ValueType::Int32));
	for length in 0..shape.total_static_size() {
		assert!(shape.check_untrusted_row(&vec![0xff; length]).is_err(), "{length} bytes");
	}
	assert!(shape.check_untrusted_row(&vec![0xff; shape.total_static_size()]).is_ok());
}

#[test]
fn a_dynamic_reference_must_stay_inside_the_row() {
	for value_type in [ValueType::Utf8, ValueType::Blob] {
		assert!(is_accepted(value_type.clone(), &reference(0, 2), b"ab"));
		assert!(is_accepted(value_type.clone(), &reference(2, 0), b"ab"));
		assert!(!is_accepted(value_type.clone(), &reference(0, 3), b"ab"));
		assert!(!is_accepted(value_type.clone(), &reference(3, 0), b"ab"));
		assert!(!is_accepted(value_type, &reference(u32::MAX, u32::MAX), b"ab"));
	}
}

#[test]
fn bytes_that_a_reader_trusts_are_checked() {
	assert!(!is_accepted(ValueType::Utf8, &reference(0, 1), &[0xff]), "the text reader skips the utf8 check");
	assert!(!is_accepted(ValueType::Utf8, &reference(0, 1), "\u{e9}".as_bytes()), "the length splits a char");
	assert!(is_accepted(ValueType::Blob, &reference(0, 1), &[0xff]));
	assert!(is_accepted(ValueType::Date, &7i32.to_le_bytes(), &[]));
	assert!(!is_accepted(ValueType::Date, &i32::MAX.to_le_bytes(), &[]));
	assert!(is_accepted(ValueType::Time, &7u64.to_le_bytes(), &[]));
	assert!(!is_accepted(ValueType::Time, &u64::MAX.to_le_bytes(), &[]));
	assert!(is_accepted(ValueType::Duration, &[0; 16], &[]));
	assert!(!is_accepted(ValueType::Duration, &[[0xff, 0xff, 0xff, 0x7f]; 4].concat(), &[]));
}

#[test]
fn a_decimal_must_fit_its_precision() {
	let decimal = ValueType::Decimal {
		precision: Precision::new(3),
		scale: Scale::new(1),
	};
	assert!(is_accepted(decimal.clone(), &999i128.to_le_bytes(), &[]));
	assert!(is_accepted(decimal.clone(), &(-999i128).to_le_bytes(), &[]));
	assert!(!is_accepted(decimal.clone(), &1000i128.to_le_bytes(), &[]));
	assert!(!is_accepted(decimal, &i128::MIN.to_le_bytes(), &[]));
}

#[test]
fn a_nested_value_must_decode() {
	let accepts = |value_type, bytes: &[u8]| {
		is_accepted(value_type, &reference(0, u32::try_from(bytes.len()).unwrap()), bytes)
	};
	let any = encode_value(&Value::Int8(3)).unwrap();
	assert!(accepts(ValueType::Any, &any));
	assert!(!accepts(ValueType::Any, &any[..1]));

	let digest = Digest::new(ValueType::Float64, 10_000).unwrap().encode();
	assert!(accepts(ValueType::digest(ValueType::Float64, 10_000), &digest));
	assert!(
		!accepts(ValueType::digest(ValueType::Float64, 20_000), &digest),
		"the reader panics on another accuracy"
	);
	assert!(!accepts(ValueType::digest(ValueType::Int64, 10_000), &digest), "the reader panics on another type");
	assert!(!accepts(ValueType::digest(ValueType::Float64, 10_000), &digest[..digest.len() - 1]));
}

#[test]
fn an_undefined_field_is_never_read() {
	let shape = pod(RowShapeField::optional_of("a", ValueType::Utf8));
	let mut row = shape.allocate_pod();
	row.as_mut_slice()[1..9].fill(0xff);
	assert!(shape.check_untrusted_row(row.freeze().as_slice()).is_ok());
}
