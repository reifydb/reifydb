// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Write};

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	util::bounded_text::BoundedText,
	value::{Value, value_type::ValueType},
};

use crate::function::{
	json::scalar::{write_scalar, write_text},
	text::value::text_too_large,
};

fn write_json(out: &mut BoundedText, value: &Value) -> fmt::Result {
	match value {
		Value::Any(inner) => write_json(out, inner),
		Value::List(items, _) | Value::Tuple(items, _) => {
			out.write_char('[')?;
			for (index, item) in items.iter().enumerate() {
				write_separator(out, index)?;
				write_json(out, item)?;
			}
			out.write_char(']')
		}
		Value::Record(fields, _) => {
			out.write_char('{')?;
			for (index, (name, field)) in fields.iter().enumerate() {
				write_separator(out, index)?;
				write_text(out, name)?;
				out.write_str(": ")?;
				write_json(out, field)?;
			}
			out.write_char('}')
		}
		scalar => write_scalar(out, scalar),
	}
}

fn write_separator(out: &mut BoundedText, index: usize) -> fmt::Result {
	match index {
		0 => Ok(()),
		_ => out.write_str(", "),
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

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		BoundedText::write(|out| write_json(out, &args[0]))
			.map(Value::Utf8)
			.ok_or_else(|| text_too_large(&ctx.fragment))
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
