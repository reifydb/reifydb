// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::utf8;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

fn to_json(value: &Value) -> String {
	match value {
		Value::None {
			..
		} => "null".to_string(),
		Value::Bool(b) => b.to_string(),
		Value::Float32(f) => f.to_string(),
		Value::Float64(f) => f.to_string(),
		Value::Int8(i) => i.to_string(),
		Value::Int16(i) => i.to_string(),
		Value::Int32(i) => i.to_string(),
		Value::Int64(i) => i.to_string(),
		Value::Int128(i) => i.to_string(),
		Value::Uint8(u) => u.to_string(),
		Value::Uint16(u) => u.to_string(),
		Value::Uint32(u) => u.to_string(),
		Value::Uint64(u) => u.to_string(),
		Value::Uint128(u) => u.to_string(),
		Value::Decimal(d) => d.to_string(),
		Value::Utf8(s) => format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")),
		Value::Enum(v) => format!("\"{}\"", v.variant.replace('\\', "\\\\").replace('"', "\\\"")),
		Value::Uuid4(u) => format!("\"{}\"", u),
		Value::Uuid7(u) => format!("\"{}\"", u),
		Value::IdentityId(id) => format!("\"{}\"", id),
		Value::Date(d) => format!("\"{}\"", d),
		Value::DateTime(dt) => format!("\"{}\"", dt),
		Value::Time(t) => format!("\"{}\"", t),
		Value::Duration(d) => format!("\"{}\"", d.to_iso_string()),
		Value::Blob(b) => format!("\"{}\"", b),
		Value::DictionaryId(id) => format!("\"{}\"", id),
		Value::Type(t) => format!("\"{}\"", t),
		Value::Digest(_) => format!("\"{}\"", value),
		Value::Any(v) => to_json(v),
		Value::List(items) => {
			let inner: Vec<String> = items.iter().map(to_json).collect();
			format!("[{}]", inner.join(", "))
		}
		Value::Tuple(items) => {
			let inner: Vec<String> = items.iter().map(to_json).collect();
			format!("[{}]", inner.join(", "))
		}
		Value::Record(fields) => {
			let inner: Vec<String> = fields
				.iter()
				.map(|(k, v)| {
					format!("\"{}\": {}", k.replace('\\', "\\\\").replace('"', "\\\""), to_json(v))
				})
				.collect();
			format!("{{{}}}", inner.join(", "))
		}
	}
}

pub struct JsonSerialize {
	info: RoutineInfo,
}

impl Default for JsonSerialize {
	fn default() -> Self {
		Self::new()
	}
}

impl JsonSerialize {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("json::serialize"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for JsonSerialize {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		let results: Vec<String> =
			(0..row_count).map(|row| to_json(&data.get_value(row_of(data.len(), row)))).collect();

		Ok(utf8(ctx.fragment.text(), results))
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Utf8(to_json(&args[0])))
	}
}

impl Function for JsonSerialize {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
