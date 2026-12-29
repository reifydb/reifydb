// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	value_type::{ValueType, field::FieldType},
};

use crate::result_set::common::ColumnData;

fn column(precision: u8, values: Vec<Decimal>) -> ColumnData {
	(
		FieldType::from(ValueType::decimal(Precision::new(precision), Scale::new(9))),
		values.into_iter().map(|value| Value::Decimal(value.rescale(9).unwrap())).collect(),
	)
}

fn dec(text: &str) -> Decimal {
	Decimal::parse(text).expect("valid decimal literal")
}

mod narrow {
	use super::*;

	fn make(values: Vec<Decimal>) -> ColumnData {
		column(38, values)
	}

	crate::delta_rle_tests! {
		constant_stride: (0..200).map(|i| dec(&format!("{i}.5"))).collect::<Vec<_>>(),
		descending_stride: (0..200).map(|i| dec(&format!("-{i}.5"))).collect::<Vec<_>>(),
	}
}

mod wide {
	use super::*;

	fn make(values: Vec<Decimal>) -> ColumnData {
		column(76, values)
	}

	crate::delta_rle_tests! {
		constant_stride: (0..200).map(|i| dec(&format!("99999999999999999999999999999999999999999999999999999999999999{i:05}.5"))).collect::<Vec<_>>(),
		descending_stride: (0..200).map(|i| dec(&format!("-99999999999999999999999999999999999999999999999999999999999999{i:05}.5"))).collect::<Vec<_>>(),
	}
}
