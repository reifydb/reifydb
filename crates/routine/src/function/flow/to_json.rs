// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use postcard::from_bytes;
use reifydb_core::{
	common::{JoinType, WindowKind},
	flow::operator::{LookupObject, OperatorDef},
	internal,
	operator_with::ChangesWith,
	sort::SortKey,
	value::column::factory::utf8,
};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_rql::expression::json::JsonExpression;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::varlen_array,
		value_type::ValueType,
	},
};
use serde::Serialize;
use serde_json::{Value as JsonValue, to_string, to_value};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JsonOperatorDef {
	SourceInlineData {},
	SourceTable {
		table: u64,
		time_domain: &'static str,
	},
	SourceView {
		view: u64,
	},
	SourceRingBuffer {
		ringbuffer: u64,
		time_domain: &'static str,
	},
	SourceSeries {
		series: u64,
		time_domain: &'static str,
	},
	Filter {
		conditions: Vec<JsonExpression>,
	},
	Gate {
		conditions: Vec<JsonExpression>,
	},
	Changes {
		with: ChangesWith,
	},
	Map {
		expressions: Vec<JsonExpression>,
	},
	Extend {
		expressions: Vec<JsonExpression>,
	},
	Join {
		join_type: JoinType,
		left: Vec<JsonExpression>,
		right: Vec<JsonExpression>,
		alias: Option<String>,
	},
	Aggregate {
		by: Vec<JsonExpression>,
		map: Vec<JsonExpression>,
	},
	Append,
	Sort {
		by: Vec<SortKey>,
	},
	Take {
		limit: usize,
	},
	Distinct {
		expressions: Vec<JsonExpression>,
	},
	Apply {
		operator: String,
		params: Vec<JsonExpression>,
	},
	SinkView {
		view: u64,
	},
	SinkSubscription {
		subscription: String,
	},
	Window {
		kind: WindowKind,
		group_by: Vec<JsonExpression>,
		aggregations: Vec<JsonExpression>,
	},
	Lookup {
		join_type: JoinType,
		right: LookupObject,
		left: Vec<JsonExpression>,
		alias: Option<String>,
	},
}

impl From<&OperatorDef> for JsonOperatorDef {
	fn from(node_type: &OperatorDef) -> Self {
		match node_type {
			OperatorDef::SourceInlineData {} => JsonOperatorDef::SourceInlineData {},
			OperatorDef::SourceTable {
				table,
				time_domain,
			} => JsonOperatorDef::SourceTable {
				table: table.0,
				time_domain: time_domain.as_str(),
			},
			OperatorDef::SourceView {
				view,
			} => JsonOperatorDef::SourceView {
				view: view.0,
			},
			OperatorDef::SourceRingBuffer {
				ringbuffer,
				time_domain,
			} => JsonOperatorDef::SourceRingBuffer {
				ringbuffer: ringbuffer.0,
				time_domain: time_domain.as_str(),
			},
			OperatorDef::SourceSeries {
				series,
				time_domain,
			} => JsonOperatorDef::SourceSeries {
				series: series.0,
				time_domain: time_domain.as_str(),
			},
			OperatorDef::Filter {
				conditions,
			} => JsonOperatorDef::Filter {
				conditions: conditions.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Gate {
				conditions,
			} => JsonOperatorDef::Gate {
				conditions: conditions.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Changes {
				with,
			} => JsonOperatorDef::Changes {
				with: with.clone(),
			},
			OperatorDef::Map {
				expressions,
			} => JsonOperatorDef::Map {
				expressions: expressions.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Extend {
				expressions,
			} => JsonOperatorDef::Extend {
				expressions: expressions.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Join {
				join_type,
				left,
				right,
				alias,
				natural: _,
				with: _,
			} => JsonOperatorDef::Join {
				join_type: *join_type,
				left: left.iter().map(|e| e.into()).collect(),
				right: right.iter().map(|e| e.into()).collect(),
				alias: alias.clone(),
			},
			OperatorDef::Aggregate {
				by,
				map,
				with: _,
			} => JsonOperatorDef::Aggregate {
				by: by.iter().map(|e| e.into()).collect(),
				map: map.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Append {
				..
			} => JsonOperatorDef::Append,
			OperatorDef::Sort {
				by,
			} => JsonOperatorDef::Sort {
				by: by.clone(),
			},
			OperatorDef::Take {
				limit,
			} => JsonOperatorDef::Take {
				limit: *limit,
			},
			OperatorDef::Distinct {
				expressions,
				with: _,
			} => JsonOperatorDef::Distinct {
				expressions: expressions.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Apply {
				operator,
				params,
				with: _,
			} => JsonOperatorDef::Apply {
				operator: operator.clone(),
				params: params.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::SinkTableView {
				view,
				..
			}
			| OperatorDef::SinkRingBufferView {
				view,
				..
			}
			| OperatorDef::SinkSeriesView {
				view,
				..
			}
			| OperatorDef::SinkQueueView {
				view,
			} => JsonOperatorDef::SinkView {
				view: view.0,
			},
			OperatorDef::SinkSubscription {
				subscription,
			} => JsonOperatorDef::SinkSubscription {
				subscription: subscription.0.to_string(),
			},
			OperatorDef::Window {
				group_by,
				aggregations,
				with,
			} => JsonOperatorDef::Window {
				kind: with.kind.clone(),
				group_by: group_by.iter().map(|e| e.into()).collect(),
				aggregations: aggregations.iter().map(|e| e.into()).collect(),
			},
			OperatorDef::Lookup {
				join_type,
				right,
				left,
				alias,
				with: _,
			} => JsonOperatorDef::Lookup {
				join_type: *join_type,
				right: *right,
				left: left.iter().map(|e| e.into()).collect(),
				alias: alias.clone(),
			},
		}
	}
}

pub struct OperatorDefToJson {
	info: RoutineInfo,
}

impl Default for OperatorDefToJson {
	fn default() -> Self {
		Self::new()
	}
}

impl OperatorDefToJson {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("flow_node::to_json"),
		}
	}
}

fn operator_json(bytes: &[u8]) -> Result<String, RoutineError> {
	let node_type: OperatorDef = from_bytes(bytes)
		.map_err(|e| ValueError(Box::new(internal!("Failed to deserialize OperatorDef: {}", e))))?;

	let json_node_type: JsonOperatorDef = (&node_type).into();

	let json_value = to_value(&json_node_type)
		.map_err(|e| ValueError(Box::new(internal!("Failed to serialize OperatorDef to JSON: {}", e))))?;

	let inner_value = match json_value {
		JsonValue::Object(map) if map.len() == 1 => {
			map.into_iter().next().map(|(_, v)| v).unwrap_or(JsonValue::Null)
		}
		JsonValue::String(_) => JsonValue::Null,
		other => other,
	};

	Ok(to_string(&inner_value)
		.map_err(|e| ValueError(Box::new(internal!("Failed to serialize OperatorDef to JSON: {}", e))))?)
}

impl<'a> Routine<FunctionContext<'a>> for OperatorDefToJson {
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
		if args.is_empty() {
			return Ok(utf8(ctx.fragment.text(), Vec::<String>::new()));
		}

		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		match &data.data {
			ViewData::Blob {
				container,
				..
			} => {
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let src = row_of(container.len(), i);
					if src < container.len() {
						let bytes = match varlen_array::get(container, src) {
							Some(b) => b,
							None => continue,
						};

						let node_type: OperatorDef = from_bytes(bytes).map_err(|e| {
							ValueError(Box::new(internal!(
								"Failed to deserialize OperatorDef: {}",
								e
							)))
						})?;

						let json_node_type: JsonOperatorDef = (&node_type).into();

						let json_value = to_value(&json_node_type).map_err(|e| {
							ValueError(Box::new(internal!(
								"Failed to serialize OperatorDef to JSON: {}",
								e
							)))
						})?;

						let inner_value = match json_value {
							JsonValue::Object(map) if map.len() == 1 => map
								.into_iter()
								.next()
								.map(|(_, v)| v)
								.unwrap_or(JsonValue::Null),
							JsonValue::String(_) => JsonValue::Null,
							other => other,
						};

						let json = to_string(&inner_value).map_err(|e| {
							ValueError(Box::new(internal!(
								"Failed to serialize OperatorDef to JSON: {}",
								e
							)))
						})?;

						result_data.push(json);
					} else {
						result_data.push(String::new());
					}
				}

				Ok(utf8(ctx.fragment.text(), result_data))
			}
			_ => Err(RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "flow_node::to_json only supports Blob input".to_string(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Blob(blob) => Ok(Value::Utf8(operator_json(blob.as_bytes())?)),
			_ => Err(RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "flow_node::to_json only supports Blob input".to_string(),
			}),
		}
	}
}

impl Function for OperatorDefToJson {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
