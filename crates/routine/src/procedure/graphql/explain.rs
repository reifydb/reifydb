// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::LazyLock};

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_rql_graphql::{
	compiler::compiler::plan::{KEYS_PARAM, PlanLimits, ReadPlan},
	document::{Definition, Document},
	parse::{ParseLimits, parse_document},
	plan_query,
	schema::{Schema, catalog::Visibility},
	values::RequestError,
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

const WHOLE_TABLE_NOTE: &str = "reads the whole table";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("graphql::explain"));

pub struct GraphqlExplain;

impl Default for GraphqlExplain {
	fn default() -> Self {
		Self::new()
	}
}

impl GraphqlExplain {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for GraphqlExplain {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn attaches_row_metadata(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let query = match ctx.params {
			Params::Ordinal(args) if args.len() == 1 => match &args[0] {
				Value::Utf8(s) => s.as_str().to_string(),
				other => {
					return Err(RoutineError::ProcedureInvalidArgumentType {
						procedure: Fragment::internal("graphql::explain"),
						argument_index: 0,
						expected: vec![ValueType::Utf8],
						actual: ArgumentType::of(other),
					});
				}
			},
			Params::Ordinal(args) => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("graphql::explain"),
					expected: 1,
					actual: args.len(),
				});
			}
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("graphql::explain"),
					expected: 1,
					actual: 0,
				});
			}
		};

		check_source(&query).map_err(|reason| RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal("graphql::explain"),
			reason,
		})?;
		let document = parse_document(&query, ParseLimits::default()).map_err(|e| {
			RoutineError::ProcedureExecutionFailed {
				procedure: Fragment::internal("graphql::explain"),
				reason: format!("{e}"),
			}
		})?;
		let visibility = match ctx.identity.is_privileged() {
			true => Visibility::Everything,
			false => Visibility::WithReadPolicy,
		};
		let schema = Schema::from_catalog(ctx.catalog, ctx.tx, visibility)?;
		let plan =
			plan_query(&schema, &document, None, &HashMap::new(), PlanLimits::default()).map_err(|e| {
				RoutineError::ProcedureExecutionFailed {
					procedure: Fragment::internal("graphql::explain"),
					reason: format!("{e}"),
				}
			})?;

		if let Some(error) = missing_variable(&document) {
			return Err(RoutineError::ProcedureExecutionFailed {
				procedure: Fragment::internal("graphql::explain"),
				reason: format!("{error}"),
			});
		}

		let rows = explain_rows(&plan);

		Ok(ProcedureOutput {
			columns: explain_columns(),
			rows,
		})
	}
}

impl Procedure for GraphqlExplain {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(explain_columns())
	}
}

fn missing_variable(document: &Document) -> Option<RequestError> {
	let operations = document.definitions.iter().filter_map(|definition| match definition {
		Definition::Operation(operation) => Some(&operation.node.variable_definitions),
		_ => None,
	});
	let without_value = operations.flatten().find(|variable| variable.node.value_by_default.is_none())?;
	Some(RequestError::MissingVariable {
		name: without_value.node.name.node.0.clone(),
		pos: without_value.pos,
	})
}

fn explain_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("field", TypeSpec::bare(ValueType::Utf8)),
		("rql", TypeSpec::bare(ValueType::Utf8)),
		("params", TypeSpec::bare(ValueType::Utf8)),
		("note", TypeSpec::bare(ValueType::Utf8)),
	])
}

fn explain_rows(plan: &ReadPlan) -> Vec<Row> {
	let mut rows: Vec<[String; 4]> = Vec::with_capacity(plan.reads.len());
	for read in &plan.reads {
		let field = read.path.join(".");
		let mut params = Vec::new();
		let mut notes = Vec::new();
		if let Some(link) = &read.link {
			let mut keys = keys_text(&link.parent_column, &plan.reads[link.parent].path.join("."));
			if let Some(junction) = &link.junction {
				let junction_field = format!("{field} (link)");
				let note = if junction.reads_whole_table {
					WHOLE_TABLE_NOTE
				} else {
					""
				};
				let junction_keys = keys_text(&junction.child_column, &junction_field);
				rows.push([junction_field, junction.rql.clone(), keys, note.to_string()]);
				keys = junction_keys;
			}
			params.push(keys);
			if link.reads_whole_table {
				notes.push(WHOLE_TABLE_NOTE.to_string());
			}
		}
		params.extend(read.params.iter().map(|(name, value)| format!("{name}: {value}")));
		if read.skip > 0 {
			notes.push(format!("skips {} rows", read.skip));
		}
		rows.push([field, read.rql.clone(), params.join(", "), notes.join(", ")]);
	}
	rows.into_iter()
		.enumerate()
		.map(|(idx, texts)| overlay_row([Value::Int32(idx as i32)].into_iter().chain(texts.map(Value::Utf8))))
		.collect()
}

fn keys_text(column: &str, field: &str) -> String {
	format!("{KEYS_PARAM}: {column} of {field}")
}
