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

fn to_json_pretty(value: &Value, indent: usize) -> String {
	let pad = "  ".repeat(indent);
	let inner_pad = "  ".repeat(indent + 1);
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
		Value::Any(v) => to_json_pretty(v, indent),
		Value::List(items) | Value::Tuple(items) => {
			if items.is_empty() {
				return "[]".to_string();
			}
			let inner: Vec<String> = items
				.iter()
				.map(|v| format!("{}{}", inner_pad, to_json_pretty(v, indent + 1)))
				.collect();
			format!("[\n{}\n{}]", inner.join(",\n"), pad)
		}
		Value::Record(fields) => {
			if fields.is_empty() {
				return "{}".to_string();
			}
			let inner: Vec<String> = fields
				.iter()
				.map(|(k, v)| {
					format!(
						"{}\"{}\": {}",
						inner_pad,
						k.replace('\\', "\\\\").replace('"', "\\\""),
						to_json_pretty(v, indent + 1)
					)
				})
				.collect();
			format!("{{\n{}\n{}}}", inner.join(",\n"), pad)
		}
	}
}

pub struct JsonPretty {
	info: RoutineInfo,
}

impl Default for JsonPretty {
	fn default() -> Self {
		Self::new()
	}
}

impl JsonPretty {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("json::pretty"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for JsonPretty {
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
			(0..row_count).map(|row| to_json_pretty(&data.get_value(row_of(data.len(), row)), 0)).collect();

		Ok(utf8(ctx.fragment.text(), results))
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Utf8(to_json_pretty(&args[0], 0)))
	}
}

impl Function for JsonPretty {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
