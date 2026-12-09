// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::interface::change::Change;
use reifydb_testing_chaos::operator::{
	event::{ChaosBatch, ChaosEvent, Row},
	view::{MaterializedRow, MaterializedView, OutputKey, RowKey},
};
use reifydb_value::value::{
	Value, date::Date, datetime::DateTime, duration::Duration, row_number::RowNumber, time::Time,
	value_type::ValueType,
};

pub fn materialize_history(
	history: &[Change],
	layout: Option<&RowLayout>,
	output_key_columns: &[String],
) -> MaterializedView {
	let mut table = MaterializedView::empty();
	for change in history {
		table.fold(change, layout);
	}
	table.rekey(&RowKey::columns(output_key_columns.to_vec()))
}

pub fn materialize_batches(batches: &[ChaosBatch], output_key_columns: &[String]) -> MaterializedView {
	let mut table = MaterializedView::empty();
	for batch in batches {
		for ev in &batch.events {
			match ev {
				ChaosEvent::Insert {
					row_number,
					row,
				} => {
					table.insert(identity_key(*row_number), row_to_materialized(row));
				}
				ChaosEvent::Update {
					row_number,
					post,
					..
				} => {
					table.insert(identity_key(*row_number), row_to_materialized(post));
				}
				ChaosEvent::Remove {
					row_number,
					..
				} => {
					table.remove(&identity_key(*row_number));
				}
			}
		}
	}
	table.rekey(&RowKey::columns(output_key_columns.to_vec()))
}

fn identity_key(row_number: RowNumber) -> OutputKey {
	OutputKey::new(vec![Value::Uint64(row_number.0)])
}

fn row_to_materialized(row: &Row) -> MaterializedRow {
	let mut mat = MaterializedRow::new();
	let bitvec_size = row.shape.fields().len().div_ceil(8);
	let bitvec_start = row.shape.header_size();
	let bitvec_end = bitvec_start + bitvec_size;
	let bitvec = if row.encoded.as_slice().len() >= bitvec_end {
		Some(&row.encoded.as_slice()[bitvec_start..bitvec_end])
	} else {
		None
	};
	for (idx, field) in row.shape.fields().iter().enumerate() {
		let defined = match bitvec {
			Some(bv) => {
				let byte_idx = idx / 8;
				let bit_idx = idx % 8;
				bv.get(byte_idx).map(|b| b & (1 << bit_idx) != 0).unwrap_or(true)
			}
			None => true,
		};
		if !defined {
			mat.set(field.name.clone(), Value::none_of(field.constraint.get_type()));
			continue;
		}

		let off = field.offset as usize;
		let size = field.size as usize;
		let buf = &row.encoded.as_slice()[off..off + size];
		let v = match field.constraint.get_type() {
			ValueType::Bool => {
				let b = buf[0] != 0;
				Value::Bool(b)
			}
			ValueType::Int8 => Value::int64(buf[0] as i8 as i64),
			ValueType::Int16 => Value::int64(i16::from_le_bytes([buf[0], buf[1]]) as i64),
			ValueType::Int32 => Value::int64(i32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as i64),
			ValueType::Int64 => {
				let mut b = [0u8; 8];
				b.copy_from_slice(&buf[..8]);
				Value::int64(i64::from_le_bytes(b))
			}
			ValueType::Uint8 => Value::uint64(buf[0] as u64),
			ValueType::Uint16 => Value::uint64(u16::from_le_bytes([buf[0], buf[1]]) as u64),
			ValueType::Uint32 => Value::uint64(u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as u64),
			ValueType::Uint64 => {
				let mut b = [0u8; 8];
				b.copy_from_slice(&buf[..8]);
				Value::uint64(u64::from_le_bytes(b))
			}
			ValueType::Float32 => {
				let mut b = [0u8; 4];
				b.copy_from_slice(&buf[..4]);
				Value::float32(f32::from_le_bytes(b))
			}
			ValueType::Float64 => {
				let mut b = [0u8; 8];
				b.copy_from_slice(&buf[..8]);
				Value::float64(f64::from_le_bytes(b))
			}
			ValueType::DateTime => {
				let mut b = [0u8; 8];
				b.copy_from_slice(&buf[..8]);
				Value::datetime(DateTime::from_nanos(i64::from_le_bytes(b)))
			}
			ValueType::Duration => {
				let mut months_b = [0u8; 4];
				months_b.copy_from_slice(&buf[..4]);
				let mut days_b = [0u8; 4];
				days_b.copy_from_slice(&buf[4..8]);
				let mut nanos_b = [0u8; 8];
				nanos_b.copy_from_slice(&buf[8..16]);
				let months = i32::from_le_bytes(months_b);
				let days = i32::from_le_bytes(days_b);
				let nanos = i64::from_le_bytes(nanos_b);
				match Duration::new(months, days, nanos) {
					Ok(d) => Value::duration(d),
					Err(_) => Value::none_of(ValueType::Duration),
				}
			}

			ValueType::Date => {
				let mut b = [0u8; 4];
				b.copy_from_slice(&buf[..4]);
				match Date::from_days_since_epoch(i32::from_le_bytes(b)) {
					Some(d) => Value::date(d),
					None => Value::none_of(ValueType::Date),
				}
			}
			ValueType::Time => {
				let mut b = [0u8; 8];
				b.copy_from_slice(&buf[..8]);
				match Time::from_nanos_since_midnight(u64::from_le_bytes(b)) {
					Some(t) => Value::time(t),
					None => Value::none_of(ValueType::Time),
				}
			}
			other => Value::none_of(other),
		};
		mat.set(field.name.clone(), v);
	}
	mat
}

#[cfg(test)]
mod tests;
