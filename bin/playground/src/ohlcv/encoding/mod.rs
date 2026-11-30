// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb::{
	arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt64Array},
	arrow_schema::{DataType, Field, FieldRef, Schema},
	extension::block_encoding::{BlockEncoding, BoundBlockEncoding, error::BlockEncodingError},
	value::{error::ValueError, value::Value},
};

pub const OHLCV: &str = "ohlcv";

const PRICES: [&str; 4] = ["open", "high", "low", "close"];
const DERIVED: [&str; 3] = ["gap", "upper", "lower"];

pub struct OhlcvEncoding;

impl BlockEncoding for OhlcvEncoding {
	fn version(&self) -> u32 {
		1
	}

	fn bind(
		&self,
		user: &[FieldRef],
		config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		if config.len() != PRICES.len() {
			return Err(invalid(format!("expects exactly open, high, low, close, got {config:?}")).into());
		}
		let mut columns = Vec::with_capacity(PRICES.len());
		for price in PRICES {
			let column = match config.iter().find(|(key, _)| key == price) {
				Some((_, Value::Utf8(column))) => column.clone(),
				_ => {
					return Err(
						invalid(format!("`{price}` must name a column, got {config:?}")).into()
					);
				}
			};
			let field = user
				.iter()
				.find(|field| field.name() == &column)
				.ok_or_else(|| invalid(format!("`{column}` is not a column of the series")))?;
			if field.data_type() != &DataType::Int64 || field.is_nullable() {
				return Err(
					invalid(format!("`{column}` must be int8, found {}", field.data_type())).into()
				);
			}
			columns.push(column);
		}
		if let Some(clash) = DERIVED.iter().find(|name| user.iter().any(|field| field.name() == *name)) {
			return Err(invalid(format!("`{clash}` is already a column of the series")).into());
		}
		let [open, high, low, close] =
			<[String; 4]>::try_from(columns).map_err(|_| invalid("four prices".into()))?;
		let mut stored = Vec::with_capacity(user.len() + 1);
		for field in user {
			if [&high, &low, &close].contains(&field.name()) {
				continue;
			}
			stored.push(Arc::clone(field));
			if field.name() == &open {
				stored.push(Arc::new(Field::new("gap", DataType::Int64, false)));
				stored.push(Arc::new(Field::new("upper", DataType::UInt64, false)));
				stored.push(Arc::new(Field::new("lower", DataType::UInt64, false)));
			}
		}
		Ok(Box::new(BoundOhlcv {
			open,
			high,
			low,
			close,
			user: user.to_vec(),
			stored,
		}))
	}
}

struct BoundOhlcv {
	open: String,
	high: String,
	low: String,
	close: String,
	user: Vec<FieldRef>,
	stored: Vec<FieldRef>,
}

impl BoundBlockEncoding for BoundOhlcv {
	fn stored_fields(&self) -> Vec<FieldRef> {
		self.stored.clone()
	}

	fn encode(&self, user: RecordBatch) -> Result<RecordBatch, ValueError> {
		let open = int64(&user, &self.open)?;
		let high = int64(&user, &self.high)?;
		let low = int64(&user, &self.low)?;
		let close = int64(&user, &self.close)?;
		let rows = user.num_rows();
		let mut gap = Vec::with_capacity(rows);
		let mut upper = Vec::with_capacity(rows);
		let mut lower = Vec::with_capacity(rows);
		for i in 0..rows {
			let next_open = open[i.saturating_sub(1)];
			gap.push(close[i]
				.checked_sub(next_open)
				.ok_or_else(|| invalid(format!("gap overflows at row {i}")))?);
			let body_high = open[i].max(close[i]);
			let body_low = open[i].min(close[i]);
			let above = high[i]
				.checked_sub(body_high)
				.ok_or_else(|| invalid(format!("upper overflows at row {i}")))?;
			let below = body_low
				.checked_sub(low[i])
				.ok_or_else(|| invalid(format!("lower overflows at row {i}")))?;
			upper.push(u64::try_from(above).map_err(|_| invalid(format!("high below body at row {i}")))?);
			lower.push(u64::try_from(below).map_err(|_| invalid(format!("low above body at row {i}")))?);
		}
		let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.stored.len());
		for field in &self.stored {
			let name = field.name().as_str();
			columns.push(match name {
				"gap" => Arc::new(Int64Array::from(gap.clone())),
				"upper" => Arc::new(UInt64Array::from(upper.clone())),
				"lower" => Arc::new(UInt64Array::from(lower.clone())),
				_ => copied(&user, name)?,
			});
		}
		assemble(&self.stored, columns)
	}

	fn decode(&self, version: u32, stored: RecordBatch) -> Result<RecordBatch, ValueError> {
		if version != 1 {
			return Err(invalid(format!("cannot decode version {version}, knows 1")).into());
		}
		let open = int64(&stored, &self.open)?;
		let gap = int64(&stored, "gap")?;
		let upper = uint64(&stored, "upper")?;
		let lower = uint64(&stored, "lower")?;
		let rows = stored.num_rows();
		let mut high = Vec::with_capacity(rows);
		let mut low = Vec::with_capacity(rows);
		let mut close = Vec::with_capacity(rows);
		for i in 0..rows {
			let next_open = open[i.saturating_sub(1)];
			let c = next_open
				.checked_add(gap[i])
				.ok_or_else(|| invalid(format!("close overflows at row {i}")))?;
			let above =
				i64::try_from(upper[i]).map_err(|_| invalid(format!("upper overflows at row {i}")))?;
			let below =
				i64::try_from(lower[i]).map_err(|_| invalid(format!("lower overflows at row {i}")))?;
			high.push(open[i]
				.max(c)
				.checked_add(above)
				.ok_or_else(|| invalid(format!("high overflows at row {i}")))?);
			low.push(open[i]
				.min(c)
				.checked_sub(below)
				.ok_or_else(|| invalid(format!("low overflows at row {i}")))?);
			close.push(c);
		}
		let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.user.len());
		for field in &self.user {
			let name = field.name();
			columns.push(match name {
				_ if *name == self.high => Arc::new(Int64Array::from(high.clone())),
				_ if *name == self.low => Arc::new(Int64Array::from(low.clone())),
				_ if *name == self.close => Arc::new(Int64Array::from(close.clone())),
				_ => copied(&stored, name)?,
			});
		}
		assemble(&self.user, columns)
	}
}

fn invalid(reason: String) -> BlockEncodingError {
	BlockEncodingError::InvalidConfig {
		name: OHLCV.to_string(),
		reason,
	}
}

fn copied(batch: &RecordBatch, name: &str) -> Result<ArrayRef, ValueError> {
	Ok(Arc::clone(batch.column_by_name(name).ok_or_else(|| invalid(format!("block has no column `{name}`")))?))
}

fn int64(batch: &RecordBatch, name: &str) -> Result<Vec<i64>, ValueError> {
	let array = copied(batch, name)?;
	let values =
		array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| invalid(format!("`{name}` is not int8")))?;
	Ok(values.values().to_vec())
}

fn uint64(batch: &RecordBatch, name: &str) -> Result<Vec<u64>, ValueError> {
	let array = copied(batch, name)?;
	let values = array
		.as_any()
		.downcast_ref::<UInt64Array>()
		.ok_or_else(|| invalid(format!("`{name}` is not uint8")))?;
	Ok(values.values().to_vec())
}

fn assemble(fields: &[FieldRef], columns: Vec<ArrayRef>) -> Result<RecordBatch, ValueError> {
	RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), columns).map_err(|e| invalid(e.to_string()).into())
}

#[cfg(test)]
mod tests;
