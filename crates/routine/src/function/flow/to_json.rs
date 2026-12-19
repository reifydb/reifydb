// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::from_bytes;
use reifydb_core::{
	common::{JoinType, WindowKind},
	flow::operator::{LookupObject, OperatorDef},
	internal,
	operator_with::ChangesWith,
	sort::{SortDirection, SortKey},
};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_rql_compiler::expression::json::JsonExpression;
use reifydb_value::{
	error::ValueError,
	fragment::sources::WithSources,
	value::{Value, value_type::ValueType},
};
use serde::Serialize;
use serde_json::{Value as JsonValue, to_string, to_value};

#[derive(Debug, Clone, Serialize)]
pub struct JsonSortKey {
	column: String,
	direction: SortDirection,
}

impl From<&SortKey> for JsonSortKey {
	fn from(key: &SortKey) -> Self {
		JsonSortKey {
			column: key.column.text().to_string(),
			direction: key.direction.clone(),
		}
	}
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonMember {
	state: u64,
	kind: WindowKind,
}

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
		by: Vec<JsonSortKey>,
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
	SinkEphemeralSubscription {
		subscription: String,
	},
	Window {
		#[serde(skip_serializing_if = "Option::is_none")]
		kind: Option<WindowKind>,
		#[serde(skip_serializing_if = "Vec::is_empty")]
		members: Vec<JsonMember>,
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
				by: by.iter().map(JsonSortKey::from).collect(),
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
			OperatorDef::SinkEphemeralSubscription {
				subscription,
			} => JsonOperatorDef::SinkEphemeralSubscription {
				subscription: subscription.0.to_string(),
			},
			OperatorDef::Window {
				group_by,
				aggregations,
				with,
			} => JsonOperatorDef::Window {
				kind: with.windows.single().map(|(kind, _)| kind.clone()),
				members: with
					.windows
					.members()
					.iter()
					.map(|member| JsonMember {
						state: member.state.0,
						kind: member.window.clone(),
					})
					.collect(),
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
	let node_type = from_bytes::<WithSources<OperatorDef>>(bytes)
		.map_err(|e| ValueError(Box::new(internal!("Failed to deserialize OperatorDef: {}", e))))?
		.value;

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

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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
