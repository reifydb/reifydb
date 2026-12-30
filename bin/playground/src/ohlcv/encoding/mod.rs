// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb::{
	column_api::block_encoding::{
		BlockEncoding, BlockField, BoundBlockEncoding, Lookback, error::BlockEncodingError,
	},
	value::{
		error::ValueError,
		value::{
			Value,
			value_type::{ValueType, field::FieldType},
		},
	},
};
use vortex_array::{
	ArrayRef, IntoArray, VortexSessionExecute,
	arrays::PrimitiveArray,
	dtype::{DType, PType},
	legacy_session,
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
		user: &[BlockField],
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
				.find(|field| field.name == column)
				.ok_or_else(|| invalid(format!("`{column}` is not a column of the series")))?;
			if field.field_type.value_type != ValueType::Int64 || field.nullable {
				return Err(
					invalid(format!("`{column}` must be int64, found {}", type_name(field))).into()
				);
			}
			columns.push(column);
		}
		if let Some(clash) = DERIVED.iter().find(|name| user.iter().any(|field| field.name == **name)) {
			return Err(invalid(format!("`{clash}` is already a column of the series")).into());
		}
		let [open, high, low, close] =
			<[String; 4]>::try_from(columns).map_err(|_| invalid("four prices".into()))?;
		let mut stored = Vec::with_capacity(user.len() + 1);
		for field in user {
			if [&high, &low, &close].contains(&&field.name) {
				continue;
			}
			stored.push(field.clone());
			if field.name == open {
				stored.push(derived("gap", ValueType::Int64));
				stored.push(derived("upper", ValueType::Uint64));
				stored.push(derived("lower", ValueType::Uint64));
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
	user: Vec<BlockField>,
	stored: Vec<BlockField>,
}

impl BoundBlockEncoding for BoundOhlcv {
	fn stored_fields(&self) -> Vec<BlockField> {
		self.stored.clone()
	}

	fn encode(&self, user: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, ValueError> {
		let open = int64(&self.user, &user, &self.open)?;
		let high = int64(&self.user, &user, &self.high)?;
		let low = int64(&self.user, &user, &self.low)?;
		let close = int64(&self.user, &user, &self.close)?;
		let rows = open.len();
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
			let name = field.name.as_str();
			columns.push(match name {
				"gap" => PrimitiveArray::from_iter(gap.clone()).into_array(),
				"upper" => PrimitiveArray::from_iter(upper.clone()).into_array(),
				"lower" => PrimitiveArray::from_iter(lower.clone()).into_array(),
				_ => copied(&self.user, &user, name)?,
			});
		}
		Ok(columns)
	}

	fn lookback(&self) -> Lookback {
		Lookback::Rows(1)
	}

	fn needs(&self, user: &[&str]) -> Vec<String> {
		let mut needs: Vec<String> = Vec::new();
		for name in user {
			let wanted: Vec<&str> = match *name {
				name if name == self.high => vec![&self.open, "gap", "upper"],
				name if name == self.low => vec![&self.open, "gap", "lower"],
				name if name == self.close => vec![&self.open, "gap"],
				name => vec![name],
			};
			for want in wanted {
				if !needs.iter().any(|need| need == want) {
					needs.push(want.to_string());
				}
			}
		}
		needs
	}

	fn decode_range(
		&self,
		version: u32,
		user: &[&str],
		stored: Vec<ArrayRef>,
		emit: Range<usize>,
	) -> Result<Vec<ArrayRef>, ValueError> {
		if version != 1 {
			return Err(invalid(format!("cannot decode version {version}, knows 1")).into());
		}
		let fields = self
			.needs(user)
			.iter()
			.map(|name| {
				self.stored
					.iter()
					.find(|field| field.name == *name)
					.cloned()
					.ok_or_else(|| invalid(format!("block has no column `{name}`")))
			})
			.collect::<Result<Vec<_>, _>>()?;
		let derives = user.iter().any(|name| *name == self.high || *name == self.low || *name == self.close);
		let prices = match derives {
			true => Some(self.prices(&fields, &stored, emit.clone())?),
			false => None,
		};
		let mut columns: Vec<ArrayRef> = Vec::with_capacity(user.len());
		for name in user {
			columns.push(match (*name, &prices) {
				(name, Some(prices)) if name == self.close => {
					PrimitiveArray::from_iter(prices.close.clone()).into_array()
				}
				(
					name,
					Some(Prices {
						high: Some(high),
						..
					}),
				) if name == self.high => PrimitiveArray::from_iter(high.clone()).into_array(),
				(
					name,
					Some(Prices {
						low: Some(low),
						..
					}),
				) if name == self.low => PrimitiveArray::from_iter(low.clone()).into_array(),
				(name, _) => copied(&fields, &stored, name)?
					.slice(emit.clone())
					.map_err(|err| invalid(err.to_string()))?,
			});
		}
		Ok(columns)
	}
}

struct Prices {
	high: Option<Vec<i64>>,
	low: Option<Vec<i64>>,
	close: Vec<i64>,
}

impl BoundOhlcv {
	fn prices(&self, fields: &[BlockField], stored: &[ArrayRef], emit: Range<usize>) -> Result<Prices, ValueError> {
		let has = |name: &str| fields.iter().any(|field| field.name == name);
		let open = int64(fields, stored, &self.open)?;
		let gap = int64(fields, stored, "gap")?;
		let upper = match has("upper") {
			true => Some(uint64(fields, stored, "upper")?),
			false => None,
		};
		let lower = match has("lower") {
			true => Some(uint64(fields, stored, "lower")?),
			false => None,
		};
		let mut high = upper.as_ref().map(|_| Vec::with_capacity(emit.len()));
		let mut low = lower.as_ref().map(|_| Vec::with_capacity(emit.len()));
		let mut close = Vec::with_capacity(emit.len());
		for i in emit {
			let next_open = open[i.saturating_sub(1)];
			let c = next_open
				.checked_add(gap[i])
				.ok_or_else(|| invalid(format!("close overflows at row {i}")))?;
			if let (Some(upper), Some(high)) = (&upper, &mut high) {
				let above = i64::try_from(upper[i])
					.map_err(|_| invalid(format!("upper overflows at row {i}")))?;
				high.push(open[i]
					.max(c)
					.checked_add(above)
					.ok_or_else(|| invalid(format!("high overflows at row {i}")))?);
			}
			if let (Some(lower), Some(low)) = (&lower, &mut low) {
				let below = i64::try_from(lower[i])
					.map_err(|_| invalid(format!("lower overflows at row {i}")))?;
				low.push(open[i]
					.min(c)
					.checked_sub(below)
					.ok_or_else(|| invalid(format!("low overflows at row {i}")))?);
			}
			close.push(c);
		}
		Ok(Prices {
			high,
			low,
			close,
		})
	}
}

fn invalid(reason: String) -> BlockEncodingError {
	BlockEncodingError::InvalidConfig {
		name: OHLCV.to_string(),
		reason,
	}
}

fn derived(name: &str, value_type: ValueType) -> BlockField {
	BlockField {
		name: name.to_string(),
		field_type: FieldType::from(value_type),
		nullable: false,
	}
}

fn type_name(field: &BlockField) -> String {
	field.field_type.value_type.to_string()
}

fn copied(fields: &[BlockField], arrays: &[ArrayRef], name: &str) -> Result<ArrayRef, ValueError> {
	let missing = || invalid(format!("block has no column `{name}`"));
	if arrays.len() != fields.len() {
		return Err(missing().into());
	}
	let index = fields.iter().position(|field| field.name == name).ok_or_else(missing)?;
	Ok(arrays[index].clone())
}

fn primitive(
	fields: &[BlockField],
	arrays: &[ArrayRef],
	name: &str,
	ptype: PType,
	label: &str,
) -> Result<PrimitiveArray, ValueError> {
	let array = copied(fields, arrays, name)?;
	if !matches!(array.dtype(), DType::Primitive(found, _) if *found == ptype) {
		return Err(invalid(format!("`{name}` is not {label}")).into());
	}
	array.execute::<PrimitiveArray>(&mut legacy_session().create_execution_ctx())
		.map_err(|err| invalid(err.to_string()).into())
}

fn int64(fields: &[BlockField], arrays: &[ArrayRef], name: &str) -> Result<Vec<i64>, ValueError> {
	Ok(primitive(fields, arrays, name, PType::I64, "int64")?.as_slice::<i64>().to_vec())
}

fn uint64(fields: &[BlockField], arrays: &[ArrayRef], name: &str) -> Result<Vec<u64>, ValueError> {
	Ok(primitive(fields, arrays, name, PType::U64, "uint64")?.as_slice::<u64>().to_vec())
}

#[cfg(test)]
mod tests;
