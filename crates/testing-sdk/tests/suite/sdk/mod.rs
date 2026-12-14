// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_testing_chaos::operator::subject::Subject;
use reifydb_testing_flow::rows::row_values;
use reifydb_value::value::{Value, try_from::TryFromValue};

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

mod members;

fn output_layout(subject: &impl Subject) -> RowLayout {
	subject.output_layout().expect("output layout").expect("the operator declares its output columns")
}

fn read<T: TryFromValue>(
	(layout, rows, row): (&RowLayout, &(impl AsRef<[Row]> + ?Sized), usize),
	name: &str,
) -> Option<T> {
	match read_value((layout, rows, row), name)? {
		Value::None {
			..
		} => None,
		value => Some(T::try_from_value(&value).unwrap()),
	}
}

fn read_value<R: AsRef<[Row]> + ?Sized>((layout, rows, row): (&RowLayout, &R, usize), name: &str) -> Option<Value> {
	row_values(layout, rows.as_ref(), name).into_iter().nth(row)
}
