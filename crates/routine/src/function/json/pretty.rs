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

fn write_pretty(out: &mut BoundedText, value: &Value, indent: usize) -> fmt::Result {
	match value {
		Value::Any(inner) => write_pretty(out, inner, indent),
		Value::List(items, _) | Value::Tuple(items, _) if items.is_empty() => out.write_str("[]"),
		Value::Record(fields, _) if fields.is_empty() => out.write_str("{}"),
		Value::List(items, _) | Value::Tuple(items, _) => {
			out.write_char('[')?;
			for (index, item) in items.iter().enumerate() {
				write_line(out, index, indent + 1)?;
				write_pretty(out, item, indent + 1)?;
			}
			write_line(out, 0, indent)?;
			out.write_char(']')
		}
		Value::Record(fields, _) => {
			out.write_char('{')?;
			for (index, (name, field)) in fields.iter().enumerate() {
				write_line(out, index, indent + 1)?;
				write_text(out, name)?;
				out.write_str(": ")?;
				write_pretty(out, field, indent + 1)?;
			}
			write_line(out, 0, indent)?;
			out.write_char('}')
		}
		scalar => write_scalar(out, scalar),
	}
}

fn write_line(out: &mut BoundedText, index: usize, indent: usize) -> fmt::Result {
	if index > 0 {
		out.write_char(',')?;
	}
	write!(out, "\n{}", "  ".repeat(indent))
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

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		BoundedText::write(|out| write_pretty(out, &args[0], 0))
			.map(Value::Utf8)
			.ok_or_else(|| text_too_large(&ctx.fragment))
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
