// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_value::value::{Value, column_view::FromColumnView, system_columns::column_view};

mod row_time;

mod batch;

mod tumbling;

mod rolling;

mod rolling_top_k;

mod rolling_unbounded;

mod tumbling_carry;

mod carry;

mod plain_rolling;

mod plain_top_k;

mod guest_sweep;

mod class;

mod plain_sliding;

mod plain_session;

mod windowed_read_error;

fn read<T: FromColumnView>((batch, row): (&RecordBatch, usize), name: &str) -> Option<T> {
	column_view(batch, name).unwrap().and_then(|column| column.get_as::<T>(row).unwrap())
}

fn read_value((batch, row): (&RecordBatch, usize), name: &str) -> Option<Value> {
	column_view(batch, name).unwrap().map(|column| column.get_value(row))
}
