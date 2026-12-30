// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb::{
	column::block::{CHUNK_ROWS, chunk_ranges},
	column_api::block_encoding::{BlockEncoding, BlockField, BoundBlockEncoding, Lookback, select_stored},
	value::{
		error::ValueError,
		value::{
			Value,
			constraint::{precision::Precision, scale::Scale},
			value_type::{ValueType, field::FieldType},
		},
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
		field_type: FieldType::from(value_type),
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

fn decode_whole(
	bound: &dyn BoundBlockEncoding,
	version: u32,
	stored: Vec<ArrayRef>,
) -> Result<Vec<ArrayRef>, ValueError> {
	let user = fields();
	let names: Vec<&str> = user.iter().map(|field| field.name.as_str()).collect();
	let picked = select_stored("ohlcv", &bound.stored_fields(), &stored, &bound.needs(&names))?;
	let rows = stored.first().map_or(0, |array| array.len());
	bound.decode_range(version, &names, picked, 0..rows)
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
	assert_eq!(contents(&decode_whole(&*bound, 1, stored).unwrap()), contents(&block));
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
	assert_eq!(contents(&decode_whole(&*bound, 1, stored).unwrap()), contents(&block));
}

#[test]
fn ohlcv_round_trips_a_bar_that_opens_away_from_the_previous_close() {
	// Real bars do not always open at the previous close; dropping the gap correction would return a
	// close, high and low that were never written.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 106, 100, 105], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	assert_eq!(stored_gap(&stored), vec![1, 3, 0], "the jump must be kept as a nonzero gap");
	assert_eq!(contents(&decode_whole(&*bound, 1, stored).unwrap()), contents(&block));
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

#[test]
fn ohlcv_range_decode_matches_the_whole_block_at_every_window() {
	// A window without its lookback row rebuilds the first close from the wrong open.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = bars(&[
		[600, 105, 108, 104, 107],
		[500, 103, 106, 102, 105],
		[400, 104, 105, 101, 103],
		[300, 102, 104, 101, 103],
		[200, 101, 103, 100, 102],
		[100, 100, 102, 99, 101],
	]);
	let stored = bound.encode(block).unwrap();
	let whole = contents(&decode_whole(&*bound, 1, stored.clone()).unwrap());
	let user = fields();
	let names: Vec<&str> = user.iter().map(|field| field.name.as_str()).collect();
	let picked = select_stored("ohlcv", &bound.stored_fields(), &stored, &bound.needs(&names)).unwrap();
	let Lookback::Rows(lookback) = bound.lookback() else {
		panic!("ohlcv must declare a row lookback");
	};
	for a in 0usize..6 {
		for b in a + 1..=6 {
			let start = a.saturating_sub(lookback);
			let window: Vec<ArrayRef> = picked.iter().map(|array| array.slice(start..b).unwrap()).collect();
			let decoded = contents(&bound.decode_range(1, &names, window, a - start..b - start).unwrap());
			let expected = (
				whole.0.iter().map(|column| column[a..b].to_vec()).collect::<Vec<_>>(),
				whole.1[a..b].to_vec(),
			);
			assert_eq!(decoded, expected, "window {a}..{b}");
		}
	}
}

#[test]
fn ohlcv_needs_only_the_stored_columns_of_the_asked_prices() {
	// Asking for close must never fetch the wicks, otherwise a narrow read pays for every column.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	assert_eq!(bound.needs(&["close"]), vec!["open", "gap"]);
	assert_eq!(bound.needs(&["high", "close"]), vec!["open", "gap", "upper"]);
	assert_eq!(bound.needs(&["ts"]), vec!["ts"]);
	let block = bars(&[[300, 102, 104, 101, 103], [200, 101, 103, 100, 102], [100, 100, 102, 99, 101]]);
	let stored = bound.encode(block.clone()).unwrap();
	let picked = select_stored("ohlcv", &bound.stored_fields(), &stored, &bound.needs(&["close"])).unwrap();
	let close = bound.decode_range(1, &["close"], picked, 0..3).unwrap();
	assert_eq!(close.len(), 1);
	assert_eq!(primitive(&close[0]).as_slice::<i64>(), primitive(&block[4]).as_slice::<i64>());
}

fn chained_bars(rows: usize) -> Vec<ArrayRef> {
	let bar = |i: i64| {
		let (open, close) = (1_000 + (i * 37) % 101, 1_000 + (i * 53) % 97);
		[i, open, open.max(close) + i % 5, open.min(close) - i % 7, close]
	};
	bars(&(0..rows as i64).rev().map(bar).collect::<Vec<_>>())
}

fn sliced(block: &[ArrayRef], rows: Range<usize>) -> Vec<ArrayRef> {
	block.iter().map(|array| array.slice(rows.clone()).unwrap()).collect()
}

#[test]
fn ohlcv_chunks_encoded_from_their_own_first_row_decode_alone_at_and_after_the_chunk_start() {
	// A chunk's first close must use its own open, otherwise it is unreadable once the previous chunk is pruned.
	let bound = OhlcvEncoding.bind(&fields(), &config()).unwrap();
	let block = chained_bars(2 * CHUNK_ROWS + 100);
	let user = fields();
	let names: Vec<&str> = user.iter().map(|field| field.name.as_str()).collect();
	let Lookback::Rows(lookback) = bound.lookback() else {
		panic!("ohlcv must declare a row lookback");
	};
	for rows in chunk_ranges(block[0].len()) {
		let chunk = sliced(&block, rows.clone());
		let stored = bound.encode(chunk.clone()).unwrap();
		assert_eq!(contents(&decode_whole(&*bound, 1, stored.clone()).unwrap()), contents(&chunk), "{rows:?}");
		let picked = select_stored("ohlcv", &bound.stored_fields(), &stored, &bound.needs(&names)).unwrap();
		for (a, b) in [(0usize, 3), (1, 4), (2, 6)] {
			let start = a.saturating_sub(lookback);
			let window = sliced(&picked, start..b);
			let decoded = contents(&bound.decode_range(1, &names, window, a - start..b - start).unwrap());
			assert_eq!(decoded, contents(&sliced(&chunk, a..b)), "{rows:?} window {a}..{b}");
		}
	}
	let whole = bound.encode(block.clone()).unwrap();
	let second = chunk_ranges(block[0].len())[1].clone();
	let unanchored = contents(&decode_whole(&*bound, 1, sliced(&whole, second.clone())).unwrap());
	assert_ne!(unanchored, contents(&sliced(&block, second)), "without an anchor the chunk must decode wrong");
}
