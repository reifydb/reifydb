// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_value::value::{
	column_view::ColumnView, dictionary::DictionaryEntryId, identity::IdentityId, value_type::ValueType,
};

use crate::value::column::{builder::ColumnBuilder, factory};

fn builder_of(column: (FieldRef, ArrayRef)) -> ColumnBuilder {
	ColumnBuilder::from_view(&ColumnView::try_from(&column).unwrap())
}

fn view(column: &(FieldRef, ArrayRef)) -> ColumnView<'_> {
	ColumnView::try_from(column).unwrap()
}

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_bool() {
	let mut col = builder_of(factory::bool("c", vec![true]));
	col.push_none();

	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_float32() {
	let mut col = builder_of(factory::float32("c", vec![1.0]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_float64() {
	let mut col = builder_of(factory::float64("c", vec![1.0]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_int8() {
	let mut col = builder_of(factory::int8("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_int16() {
	let mut col = builder_of(factory::int16("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_int32() {
	let mut col = builder_of(factory::int32("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_int64() {
	let mut col = builder_of(factory::int64("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_int128() {
	let mut col = builder_of(factory::int128("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_string() {
	let mut col = builder_of(factory::utf8("c", vec!["a"]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_uint8() {
	let mut col = builder_of(factory::uint8("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_uint16() {
	let mut col = builder_of(factory::uint16("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_uint32() {
	let mut col = builder_of(factory::uint32("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_uint64() {
	let mut col = builder_of(factory::uint64("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_uint128() {
	let mut col = builder_of(factory::uint128("c", vec![1]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_identity_id() {
	let (_, clock, rng) = test_clock_and_rng();
	let mut col = builder_of(factory::identity_id("c", vec![IdentityId::generate(&clock, &rng)]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_dictionary_id() {
	let mut col = builder_of(factory::dictionary_id("c", vec![DictionaryEntryId::U4(10)]));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
	assert_eq!(col.len(), 2);
}

#[test]
fn test_none_on_option() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Bool, 5));
	col.push_none();
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 6);
	assert!(!col.is_defined(0));
	assert!(!col.is_defined(5));
}
