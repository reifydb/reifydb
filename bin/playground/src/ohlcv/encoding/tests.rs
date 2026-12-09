// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	extension::block_encoding::{BlockEncoding, BlockField},
	value::value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute, arrays::PrimitiveArray, legacy_session};

use super::{OhlcvEncoding, PRICES};
use crate::equity::{EquityConfig, generate};

fn config() -> Vec<(String, Value)> {
	PRICES.iter().map(|price| (price.to_string(), Value::Utf8(price.to_string()))).collect()
}

fn field(name: &str, value_type: ValueType) -> BlockField {
	BlockField {
		name: name.to_string(),
		field_type: FieldType {
			value_type: Some(value_type),
			..FieldType::default()
		},
		nullable: false,
	}
}

fn fields() -> Vec<BlockField> {
	let mut fields = vec![field("ts", ValueType::Int64)];
	for price in PRICES {
		fields.push(field(price, ValueType::Int64));
	}
	fields.push(field("volume", ValueType::Uint64));
	fields
}

fn primitive(array: &ArrayRef) -> PrimitiveArray {
	array.clone().execute::<PrimitiveArray>(&mut legacy_session().create_execution_ctx()).unwrap()
}

fn contents(block: &[ArrayRef]) -> (Vec<Vec<i64>>, Vec<u64>) {
	let (volume, prices) = block.split_last().unwrap();
	(
		prices.iter().map(|array| primitive(array).as_slice::<i64>().to_vec()).collect(),
		primitive(volume).as_slice::<u64>().to_vec(),
	)
}

fn bars_desc() -> Vec<ArrayRef> {
	let bars = generate(&EquityConfig {
		days: 1,
		..EquityConfig::default()
	});
	let desc =
		|values: &[i64]| -> ArrayRef { PrimitiveArray::from_iter(values.iter().rev().copied()).into_array() };
	vec![
		desc(&bars.ts),
		desc(&bars.open),
		desc(&bars.high),
		desc(&bars.low),
		desc(&bars.close),
		PrimitiveArray::from_iter(bars.volume.iter().rev().copied()).into_array(),
	]
}

#[test]
fn ohlcv_round_trips_a_block_in_key_desc_order() {
	// Blocks seal in key descending order; a segment cut off by one row corrupts every later price.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars_desc();
	assert!(block[0].len() > 1, "the fixture must span several rows");
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(contents(&bound.decode(1, stored).unwrap()), contents(&block));
}

#[test]
fn ohlcv_stores_open_gap_upper_lower_in_place_of_the_prices() {
	// Storing high, low or close next to the derived columns would keep the bytes the encoding exists to
	// remove.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let names: Vec<_> = bound.stored_fields().iter().map(|field| field.name.clone()).collect();
	assert_eq!(names, vec!["ts", "open", "gap", "upper", "lower", "volume"]);
	let stored = bound.encode(bars_desc()).unwrap();
	assert_eq!(stored.len(), names.len());
}

fn bars(rows: &[[i64; 5]]) -> Vec<ArrayRef> {
	// Rows are ts, open, high, low, close in stored order, newest first, as a seal writes them.
	let column = |c: usize| -> ArrayRef { PrimitiveArray::from_iter(rows.iter().map(|r| r[c])).into_array() };
	let volume = PrimitiveArray::from_iter(rows.iter().map(|_| 1u64)).into_array();
	vec![column(0), column(1), column(2), column(3), column(4), volume]
}

fn stored_gap(stored: &[ArrayRef]) -> Vec<i64> {
	primitive(&stored[2]).as_slice::<i64>().to_vec()
}

#[test]
fn ohlcv_gap_is_zero_where_a_bar_opens_at_the_previous_close() {
	// The encoding only saves bytes if a chained series stores gap as zeros; walking the chain the wrong
	// way makes every gap a bar-to-bar move and brings the noise back.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 103, 100, 102], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(stored_gap(&stored), vec![1, 0, 0], "only the newest bar may carry a nonzero gap");
	assert_eq!(contents(&bound.decode(1, stored).unwrap()), contents(&block));
}

#[test]
fn ohlcv_round_trips_a_bar_that_opens_away_from_the_previous_close() {
	// Real bars do not always open at the previous close; dropping the gap correction would return a
	// close, high and low that were never written.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 106, 100, 105], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(stored_gap(&stored), vec![1, 3, 0], "the jump must be kept as a nonzero gap");
	assert_eq!(contents(&bound.decode(1, stored).unwrap()), contents(&block));
}

#[test]
fn ohlcv_bind_rejects_a_decimal_price() {
	// A decimal price would be read as raw int64 words and decode to garbage.
	let mut fields = fields();
	fields[1] = field("open", ValueType::decimal(Precision::new(38), Scale::new(4)));
	let err = OhlcvEncoding.bind(&fields, &config()).err().expect("bind must reject a decimal open");
	assert_eq!(err.0.code, "BENC_008");
	assert!(err.0.message.contains("open"), "the error must name the column: {}", err.0.message);
}
