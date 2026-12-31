// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod explain;
pub mod explain_import;
pub mod import;

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::error::{ArgumentType, RoutineError, graphql::GraphqlError};
use reifydb_rql_graphql::{
	QueryFault,
	describe::{Statement, describe, error::DescribeFault},
	document::Document,
	parse::{ParseLimits, fragment::fragment_at, parse_document},
};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{named_columns, overlay_row, rql::check_source};

struct Described<'a> {
	file: &'a str,
	statements: Vec<Statement>,
}

fn described<'a>(params: &'a Params, procedure: &'static str) -> Result<Described<'a>, RoutineError> {
	let [file, namespace] = texts(params, procedure)?;
	let document = read_document(file, procedure)?;
	let statements = describe(&document, None, namespace).map_err(|error| match &error.fault {
		DescribeFault::WrongNamespace {
			..
		} => RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(procedure),
			reason: error.fault.to_string(),
		},
		_ => wrong(file, error.to_string(), &error.faults()),
	})?;
	Ok(Described {
		file,
		statements,
	})
}

fn read_document(text: &str, procedure: &'static str) -> Result<Document, RoutineError> {
	check_source(text).map_err(|reason| RoutineError::ProcedureExecutionFailed {
		procedure: Fragment::internal(procedure),
		reason,
	})?;
	parse_document(text, ParseLimits::default()).map_err(|error| {
		RoutineError::from(GraphqlError::Unreadable {
			fragment: fragment_at(text, error.position()),
			message: error.to_string(),
		})
	})
}

fn wrong(text: &str, message: String, faults: &[QueryFault]) -> RoutineError {
	let place = faults.iter().flat_map(|fault| &fault.positions).next();
	RoutineError::from(GraphqlError::Wrong {
		fragment: place.map_or(Fragment::None, |pos| fragment_at(text, *pos)),
		message,
	})
}

fn texts<'a>(params: &'a Params, procedure: &'static str) -> Result<[&'a str; 2], RoutineError> {
	let args = match params {
		Params::Ordinal(args) => args.as_slice(),
		_ => &[],
	};
	let [file, namespace] = args else {
		return Err(RoutineError::ProcedureArityMismatch {
			procedure: Fragment::internal(procedure),
			expected: 2,
			actual: args.len(),
		});
	};
	Ok([text(file, 0, procedure)?, text(namespace, 1, procedure)?])
}

fn text<'a>(value: &'a Value, index: usize, procedure: &'static str) -> Result<&'a str, RoutineError> {
	match value {
		Value::Utf8(text) => Ok(text.as_str()),
		other => Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(procedure),
			argument_index: index,
			expected: vec![ValueType::Utf8],
			actual: ArgumentType::of(other),
		}),
	}
}

fn statement_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("object", TypeSpec::bare(ValueType::Utf8)),
		("rql", TypeSpec::bare(ValueType::Utf8)),
	])
}

fn statement_rows(statements: &[Statement]) -> Vec<Row> {
	statements
		.iter()
		.enumerate()
		.map(|(index, statement)| {
			overlay_row([
				Value::Int32(index as i32),
				Value::Utf8(statement.object.clone()),
				Value::Utf8(statement.rql.clone()),
			])
		})
		.collect()
}
