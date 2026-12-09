// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::change::StagedBatch;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::value::{Value, system_columns::column_view};

use crate::common::{Row, normalize_aggregated, random_rows, run_path_incremental, run_path_snapshot};

#[test]
fn extend_parity() {
	let rql = "from app::t | extend { qty_x2: qty * 2 }";
	for case in 0..16 {
		let seed: u64 = 10_000 + case;
		let count = ((seed % 9) + 1) as usize;
		let rows = random_rows(seed, count, 1_000);
		let a = normalize_aggregated(run_path_snapshot(rql, &rows));
		let b = normalize_aggregated(run_path_incremental(rql, &rows));
		assert_eq!(
			a, b,
			"EXTEND parity failed for seed={} rows={:?}\nsnapshot path={:?}\nincremental={:?}",
			seed, rows, a, b
		);
	}
}

fn as_i64(value: Value) -> i64 {
	match value {
		Value::Int8(v) => v as i64,
		Value::Int16(v) => v as i64,
		Value::Int32(v) => v as i64,
		Value::Int64(v) => v,
		other => panic!("expected an integer qty/qty_x2 value, got {:?}", other),
	}
}

fn qty_and_doubled(batches: Vec<StagedBatch>) -> Vec<(i64, i64)> {
	// Pulls (qty, qty_x2) per row so the assertion is independent of batch and row ordering.
	let mut out = Vec::new();
	for (_, layout, rows) in batches {
		let cols = collect_batch(&layout, &rows).unwrap();
		let qty_col = column_view(&cols, "qty").unwrap().expect("output must carry the source qty column");
		let x2_col = column_view(&cols, "qty_x2").unwrap().expect("EXTEND must add the computed qty_x2 column");
		for i in 0..cols.num_rows() {
			out.push((as_i64(qty_col.get_value(i)), as_i64(x2_col.get_value(i))));
		}
	}
	out
}

#[test]
fn extend_appends_doubled_qty() {
	// The parity tests only compare the two paths to each other, so a pass-through stub would satisfy both
	// equally; this pins the extended column's presence and its computed value.
	let rql = "from app::t | extend { qty_x2: qty * 2 }";
	let rows = vec![
		Row {
			id: 1,
			qty: 10,
			ts_ms: 100,
		},
		Row {
			id: 2,
			qty: 0,
			ts_ms: 200,
		},
		Row {
			id: 3,
			qty: 7,
			ts_ms: 300,
		},
	];

	let pairs = qty_and_doubled(run_path_snapshot(rql, &rows));

	assert_eq!(pairs.len(), rows.len(), "every source row must be delivered with its extended column");
	for (qty, qty_x2) in pairs {
		assert_eq!(qty_x2, 2 * qty, "EXTEND must set qty_x2 = qty * 2");
	}
}
