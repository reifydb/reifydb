// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use rand::SeedableRng;
use reifydb_codec::row::shape::{RowFamily, RowShapeField};
use reifydb_value::value::value_type::ValueType;

use super::*;
use crate::chaos::schema::KeyStrategy;

fn shape(fields: &[(&str, ValueType)]) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		fields.iter().map(|(n, t)| RowShapeField::unconstrained(*n, t.clone())).collect(),
	)
}

fn schema_basic() -> ChaosSchema {
	ChaosSchema {
		input_shape: shape(&[
			("base", ValueType::Utf8),
			("quote", ValueType::Utf8),
			("slot", ValueType::Uint64),
			("price", ValueType::Float64),
		]),
		output_shape: shape(&[
			("base", ValueType::Utf8),
			("quote", ValueType::Utf8),
			("slot", ValueType::Uint64),
		]),
		key_strategy: KeyStrategy::hash_of(["base", "quote", "slot"]),
		output_key_columns: vec!["base".into(), "quote".into(), "slot".into()],
		time_column: None,
	}
}

fn registry_basic() -> ColumnRegistry {
	let mut reg = ColumnRegistry::new();
	reg.register("base", samplers::utf8_choices(&["A", "B"]));
	reg.register("quote", samplers::utf8_choices(&["SOL", "USDC"]));
	reg.register("slot", samplers::u64_range(1..100));
	reg.register("price", samplers::f64_range(1.0..10.0));
	reg
}

#[test]
fn sample_row_is_reproducible_for_a_seed() {
	let schema = schema_basic();
	let registry = registry_basic();

	let mut rng_a = StdRng::seed_from_u64(42);
	let mut rng_b = StdRng::seed_from_u64(42);
	let (row_a, _) = sample_row(&schema, &registry, &mut rng_a, 1);
	let (row_b, _) = sample_row(&schema, &registry, &mut rng_b, 1);

	assert_eq!(row_a.number, row_b.number);
	assert_eq!(row_a.shape, row_b.shape);

	assert_eq!(row_a.encoded.as_slice(), row_b.encoded.as_slice());
}

#[test]
fn sample_row_different_seeds_diverge() {
	let schema = schema_basic();
	let registry = registry_basic();

	let mut diverged = 0;
	for s in 0..20u64 {
		let mut rng_a = StdRng::seed_from_u64(s);
		let mut rng_b = StdRng::seed_from_u64(s + 100);
		let (row_a, _) = sample_row(&schema, &registry, &mut rng_a, 1);
		let (row_b, _) = sample_row(&schema, &registry, &mut rng_b, 1);
		if row_a.encoded.as_slice() != row_b.encoded.as_slice() {
			diverged += 1;
		}
	}
	assert!(diverged > 15, "expected most seed pairs to produce different rows; got {diverged}/20");
}

#[test]
fn hash_of_collides_on_same_key_columns() {
	let schema = schema_basic();
	let mut reg = ColumnRegistry::new();
	reg.register("base", samplers::constant(Value::utf8("A")));
	reg.register("quote", samplers::constant(Value::utf8("SOL")));
	reg.register("slot", samplers::constant(Value::uint64(42u64)));
	reg.register("price", samplers::f64_range(0.0..1000.0));

	let mut rng = StdRng::seed_from_u64(1);
	let (row_a, _) = sample_row(&schema, &reg, &mut rng, 1);
	let (row_b, _) = sample_row(&schema, &reg, &mut rng, 2);
	let (row_c, _) = sample_row(&schema, &reg, &mut rng, 3);

	assert_eq!(row_a.number, row_b.number, "constant key cols -> same RowNumber");
	assert_eq!(row_b.number, row_c.number);
}

#[test]
fn row_constraint_overrides_sampled_values() {
	let schema = ChaosSchema {
		input_shape: shape(&[
			("base_volume", ValueType::Float64),
			("price", ValueType::Float64),
			("quote_volume", ValueType::Float64),
		]),
		output_shape: shape(&[("base_volume", ValueType::Float64)]),
		key_strategy: KeyStrategy::Sequential,
		output_key_columns: vec!["base_volume".into()],
		time_column: None,
	};
	let mut reg = ColumnRegistry::new();
	reg.register("base_volume", samplers::constant(Value::float64(2.0_f64)));
	reg.register("price", samplers::constant(Value::float64(3.0_f64)));

	reg.register("quote_volume", samplers::constant(Value::float64(0.0_f64)));
	reg.set_constraint(Arc::new(|content| {
		let bv = content.f64("base_volume").unwrap();
		let p = content.f64("price").unwrap();
		content.set("quote_volume", Value::float64(bv * p));
	}));

	let mut rng = StdRng::seed_from_u64(0);
	let (row, content) = sample_row(&schema, &reg, &mut rng, 1);

	assert!((content.f64("quote_volume").unwrap() - 6.0).abs() < 1e-12);

	let quote_volume_field =
		row.shape.find_field_index("quote_volume").and_then(|i| row.shape.get_field(i)).expect("field");
	let buf = &row.encoded.as_slice()[quote_volume_field.offset as usize
		..(quote_volume_field.offset as usize + quote_volume_field.size as usize)];
	let mut bytes = [0u8; 8];
	bytes.copy_from_slice(buf);
	let v = f64::from_le_bytes(bytes);
	assert!((v - 6.0).abs() < 1e-12, "quote_volume should be 2.0 * 3.0 = 6.0, got {v}");
}

#[test]
fn registry_validate_catches_missing_sampler() {
	let s = shape(&[("a", ValueType::Int64), ("b", ValueType::Int64)]);
	let mut reg = ColumnRegistry::new();
	reg.register("a", samplers::constant(Value::int64(0_i64)));

	let missing = reg.validate(&s).expect_err("should reject");
	assert_eq!(missing, vec!["b".to_string()]);
}

#[test]
fn registry_validate_reports_all_missing_columns() {
	let s = shape(&[("a", ValueType::Int64), ("b", ValueType::Int64), ("c", ValueType::Int64)]);
	let reg = ColumnRegistry::new();
	let missing = reg.validate(&s).expect_err("should reject");

	assert_eq!(missing, vec!["a".to_string(), "b".to_string(), "c".to_string()]);
}

#[test]
fn registry_validate_accepts_full_coverage() {
	let s = shape(&[("a", ValueType::Int64)]);
	let mut reg = ColumnRegistry::new();
	reg.register("a", samplers::constant(Value::int64(0_i64)));
	assert!(reg.validate(&s).is_ok());
}

#[test]
fn samplers_select_picks_from_set() {
	let s = samplers::select(&[Value::int64(1_i64), Value::int64(2_i64), Value::int64(3_i64)]);
	let mut rng = StdRng::seed_from_u64(0);
	let mut seen = HashSet::new();
	for _ in 0..100 {
		seen.insert(format!("{:?}", s(&mut rng)));
	}
	assert_eq!(seen.len(), 3, "expected all 3 values eventually; saw {seen:?}");
}

#[test]
fn samplers_f64_range_is_in_bounds() {
	let s = samplers::f64_range(5.0..10.0);
	let mut rng = StdRng::seed_from_u64(0);
	for _ in 0..1000 {
		let v = s(&mut rng);
		let f = match v {
			Value::Float64(of) => of.value(),
			_ => panic!("expected Float64"),
		};
		assert!((5.0..10.0).contains(&f), "out of range: {f}");
	}
}

#[test]
fn samplers_datetime_range_is_in_bounds() {
	let s = samplers::datetime_range(
		DateTime::from_epoch_secs(1_000).unwrap()..DateTime::from_epoch_secs(2_000).unwrap(),
	);
	let mut rng = StdRng::seed_from_u64(0);
	for _ in 0..1000 {
		let secs = match s(&mut rng) {
			Value::DateTime(dt) => dt.to_epoch_secs(),
			other => panic!("expected DateTime, got {other:?}"),
		};
		assert!((1_000..2_000).contains(&secs), "out of range: {secs}");
	}
}

#[test]
fn samplers_duration_range_is_in_bounds() {
	let s = samplers::duration_range(Duration::from_seconds(0).unwrap()..Duration::from_seconds(3_600).unwrap());
	let mut rng = StdRng::seed_from_u64(0);
	for _ in 0..1000 {
		let secs = match s(&mut rng) {
			Value::Duration(d) => d.seconds().unwrap(),
			other => panic!("expected Duration, got {other:?}"),
		};
		assert!((0..3_600).contains(&secs), "out of range: {secs}");
	}
}

#[test]
fn row_content_typed_accessors() {
	let mut c = RowContent::new();
	c.set("f", Value::float64(1.5_f64));
	c.set("u", Value::uint64(42u64));
	c.set("i", Value::int64(-7_i64));
	c.set("s", Value::utf8("hello"));
	c.set("b", Value::Boolean(true));

	assert_eq!(c.f64("f"), Some(1.5));
	assert_eq!(c.u64("u"), Some(42));
	assert_eq!(c.i64("i"), Some(-7));
	assert_eq!(c.utf8("s"), Some("hello"));
	assert_eq!(c.boolean("b"), Some(true));

	assert_eq!(c.f64("u"), None);
	assert_eq!(c.utf8("f"), None);
	assert_eq!(c.f64("missing"), None);
}
