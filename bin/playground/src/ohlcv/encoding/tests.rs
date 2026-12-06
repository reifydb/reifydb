// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb::{
	arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt64Array},
	arrow_schema::{DataType, Field, FieldRef, Schema},
	extension::block_encoding::BlockEncoding,
	value::value::Value,
};

use super::{OhlcvEncoding, PRICES};
use crate::equity::{EquityConfig, generate};

fn config() -> Vec<(String, Value)> {
	PRICES.iter().map(|price| (price.to_string(), Value::Utf8(price.to_string()))).collect()
}

fn fields() -> Vec<FieldRef> {
	let mut fields: Vec<FieldRef> = vec![Arc::new(Field::new("ts", DataType::Int64, false))];
	for price in PRICES {
		fields.push(Arc::new(Field::new(price, DataType::Int64, false)));
	}
	fields.push(Arc::new(Field::new("volume", DataType::UInt64, false)));
	fields
}

fn bars_desc() -> RecordBatch {
	let bars = generate(&EquityConfig {
		days: 1,
		..EquityConfig::default()
	});
	let desc =
		|values: &[i64]| -> ArrayRef { Arc::new(Int64Array::from_iter_values(values.iter().rev().copied())) };
	let columns: Vec<ArrayRef> = vec![
		desc(&bars.ts),
		desc(&bars.open),
		desc(&bars.high),
		desc(&bars.low),
		desc(&bars.close),
		Arc::new(UInt64Array::from_iter_values(bars.volume.iter().rev().copied())),
	];
	RecordBatch::try_new(Arc::new(Schema::new(fields())), columns).unwrap()
}

#[test]
fn ohlcv_round_trips_a_block_in_key_desc_order() {
	// Blocks seal in key descending order; a segment cut off by one row corrupts every later price.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars_desc();
	assert!(block.num_rows() > 1, "the fixture must span several rows");
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(bound.decode(1, stored).unwrap(), block);
}

#[test]
fn ohlcv_stores_open_gap_upper_lower_in_place_of_the_prices() {
	// Storing high, low or close next to the derived columns would keep the bytes the encoding exists to
	// remove.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let names: Vec<_> = bound.stored_fields().iter().map(|field| field.name().clone()).collect();
	assert_eq!(names, vec!["ts", "open", "gap", "upper", "lower", "volume"]);
	let stored = bound.encode(bars_desc()).unwrap();
	let stored_names: Vec<_> = stored.schema().fields().iter().map(|field| field.name().clone()).collect();
	assert_eq!(stored_names, names);
}

fn bars(rows: &[[i64; 5]]) -> RecordBatch {
	// Rows are ts, open, high, low, close in stored order, newest first, as a seal writes them.
	let column = |c: usize| -> ArrayRef { Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r[c]))) };
	let volume: ArrayRef = Arc::new(UInt64Array::from_iter_values(rows.iter().map(|_| 1)));
	let columns = vec![column(0), column(1), column(2), column(3), column(4), volume];
	RecordBatch::try_new(Arc::new(Schema::new(fields())), columns).unwrap()
}

fn stored_gap(stored: &RecordBatch) -> Vec<i64> {
	stored.column_by_name("gap").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
}

#[test]
fn ohlcv_gap_is_zero_where_a_bar_opens_at_the_previous_close() {
	// The encoding only saves bytes if a chained series stores gap as zeros; walking the chain the wrong
	// way makes every gap a bar-to-bar move and brings the noise back.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 103, 100, 102], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(stored_gap(&stored), vec![1, 0, 0], "only the newest bar may carry a nonzero gap");
	assert_eq!(bound.decode(1, stored).unwrap(), block);
}

#[test]
fn ohlcv_round_trips_a_bar_that_opens_away_from_the_previous_close() {
	// Real bars do not always open at the previous close; dropping the gap correction would return a
	// close, high and low that were never written.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 106, 100, 105], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(stored_gap(&stored), vec![1, 3, 0], "the jump must be kept as a nonzero gap");
	assert_eq!(bound.decode(1, stored).unwrap(), block);
}

#[test]
fn ohlcv_bind_rejects_a_decimal_price() {
	// A decimal price would be read as raw int64 words and decode to garbage.
	let mut fields = fields();
	fields[1] = Arc::new(Field::new("open", DataType::Decimal128(38, 4), false));
	let err = OhlcvEncoding.bind(&fields, &config()).err().expect("bind must reject a decimal open");
	assert_eq!(err.0.code, "BENC_008");
	assert!(err.0.message.contains("open"), "the error must name the column: {}", err.0.message);
}
