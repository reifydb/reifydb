// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	error::diagnostic::flow::{
		flow_append_lane_mismatch, flow_extern_unsupported_on_wasm, flow_missing_input_edge,
		flow_operator_input_arity, flow_parent_operator_not_found, flow_unknown_diff_origin,
		flow_unknown_operator, flow_unsupported_operator,
		operator::flow_operator_row_without_time,
		parameter::{
			flow_parameter_column_not_found, flow_parameter_invalid_duration, flow_parameter_missing,
			flow_parameter_unknown, flow_parameter_wrong_kind,
		},
		sink::{
			flow_sink_dictionary_entry_not_found, flow_sink_dictionary_not_found,
			flow_sink_enum_column_mismatch, flow_sink_missing_series_key, flow_sink_missing_system_column,
			flow_sink_missing_system_column_in_batch, flow_sink_not_a_source_family,
			flow_sink_unknown_dictionary,
		},
	},
	flow::parameter::ParameterKind,
	interface::catalog::flow::OperatorId,
};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	value::{row_number::RowNumber, value_type::ValueType},
};

use crate::operator::sink::dictionaries::OmittedDictionary;

#[derive(Debug, thiserror::Error)]
pub enum FlowGraphError {
	#[error("flow operator kind '{kind}' is not supported in persistent flows")]
	UnsupportedNode {
		kind: &'static str,
	},

	#[error("flow operator '{operator}' requires {expected} inputs, but the DAG provided {found}")]
	NodeInputArity {
		operator: &'static str,
		expected: &'static str,
		found: usize,
	},

	#[error("append lanes disagree on column '{column}': the first lane is {expected}, the second is {found}")]
	AppendLaneMismatch {
		column: String,
		expected: String,
		found: String,
	},

	#[error("parent operator not found while wiring flow operator input: {input}")]
	ParentOperatorNotFound {
		input: String,
	},

	#[error("unknown flow operator '{operator}'")]
	UnknownOperator {
		operator: String,
	},

	#[error("FFI operators are not supported on the wasm target")]
	ExternUnsupportedOnWasm,

	#[error("flow operator is missing a required input edge")]
	MissingInputEdge,

	#[error("{operator} operator received a diff from an unknown operator")]
	UnknownDiffOrigin {
		operator: &'static str,
		origin: Option<String>,
	},
}

impl IntoDiagnostic for FlowGraphError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			FlowGraphError::UnsupportedNode {
				kind,
			} => flow_unsupported_operator(kind),
			FlowGraphError::NodeInputArity {
				operator,
				expected,
				found,
			} => flow_operator_input_arity(operator, expected, found),
			FlowGraphError::AppendLaneMismatch {
				column,
				expected,
				found,
			} => flow_append_lane_mismatch(&column, &expected, &found),
			FlowGraphError::ParentOperatorNotFound {
				input,
			} => flow_parent_operator_not_found(input),
			FlowGraphError::UnknownOperator {
				operator,
			} => flow_unknown_operator(&operator),
			FlowGraphError::ExternUnsupportedOnWasm => flow_extern_unsupported_on_wasm(),
			FlowGraphError::MissingInputEdge => flow_missing_input_edge(),
			FlowGraphError::UnknownDiffOrigin {
				operator,
				origin,
			} => flow_unknown_diff_origin(operator, origin),
		}
	}
}

impl From<FlowGraphError> for ValueError {
	fn from(err: FlowGraphError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

#[derive(Debug, thiserror::Error)]
pub enum FlowSinkError {
	#[error("row at index {row_idx} is missing the '{column}' system column")]
	MissingSystemColumn {
		column: &'static str,
		row_idx: usize,
	},

	#[error("batch is missing the '{column}' system column")]
	MissingSystemColumnInBatch {
		column: &'static str,
	},

	#[error("dictionary {dictionary_id} not found for view column '{column}'")]
	DictionaryNotFound {
		dictionary_id: String,
		column: String,
	},

	#[error("dictionary {dictionary_id} has no entry for a value removed from view column '{column}'")]
	DictionaryEntryNotFound {
		dictionary_id: String,
		column: String,
	},

	#[error("a view sink cannot encode a row of the {family} family")]
	NotASourceFamily {
		family: String,
	},

	#[error("view '{view}' declares column '{column}' as {declared}, but its query gives {}", given.1)]
	EnumColumnMismatch {
		view: String,
		column: String,
		declared: String,
		given: (String, String),
	},

	#[error("the dictionary of column '{column}' of view '{view}' is not known")]
	UnknownDictionary {
		view: String,
		column: String,
		omitted: Option<OmittedDictionary>,
	},

	#[error("row at index {row_idx} of view '{view}' has no series key in column '{column}'")]
	MissingSeriesKey {
		view: String,
		column: String,
		row_idx: usize,
	},
}

impl IntoDiagnostic for FlowSinkError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			FlowSinkError::MissingSystemColumn {
				column,
				row_idx,
			} => flow_sink_missing_system_column(column, row_idx),
			FlowSinkError::MissingSystemColumnInBatch {
				column,
			} => flow_sink_missing_system_column_in_batch(column),
			FlowSinkError::DictionaryNotFound {
				dictionary_id,
				column,
			} => flow_sink_dictionary_not_found(dictionary_id, &column),
			FlowSinkError::DictionaryEntryNotFound {
				dictionary_id,
				column,
			} => flow_sink_dictionary_entry_not_found(dictionary_id, &column),
			FlowSinkError::NotASourceFamily {
				family,
			} => flow_sink_not_a_source_family(&family),
			FlowSinkError::EnumColumnMismatch {
				view,
				column,
				declared,
				given,
			} => flow_sink_enum_column_mismatch(&view, &column, &declared, (&given.0, &given.1)),
			FlowSinkError::UnknownDictionary {
				view,
				column,
				omitted,
			} => flow_sink_unknown_dictionary(
				&view,
				&column,
				omitted.as_ref().map(|omitted| (omitted.operator.as_str(), omitted.parameter.as_str())),
			),
			FlowSinkError::MissingSeriesKey {
				view,
				column,
				row_idx,
			} => flow_sink_missing_series_key(&view, &column, row_idx),
		}
	}
}

impl From<FlowSinkError> for ValueError {
	fn from(err: FlowSinkError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

#[derive(Debug, thiserror::Error)]
pub enum FlowOperatorError {
	#[error("operator {operator} emitted row {row} without #time")]
	RowWithoutTime {
		operator: OperatorId,
		row: RowNumber,
	},
}

impl IntoDiagnostic for FlowOperatorError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			FlowOperatorError::RowWithoutTime {
				operator,
				row,
			} => flow_operator_row_without_time(operator, row),
		}
	}
}

impl From<FlowOperatorError> for ValueError {
	fn from(err: FlowOperatorError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

#[derive(Debug, thiserror::Error)]
pub enum FlowParameterError {
	#[error("{operator} has no parameter '{parameter}'")]
	Unknown {
		operator: String,
		parameter: String,
		known: Vec<String>,
	},

	#[error("parameter '{parameter}' of {operator} is {found}")]
	WrongKind {
		operator: String,
		parameter: String,
		expected: ParameterKind,
		found: ValueType,
	},

	#[error("{operator} needs the parameter '{parameter}'")]
	Missing {
		operator: String,
		parameter: String,
		expected: ParameterKind,
	},

	#[error("parameter '{parameter}' of {operator} is '{text}', which is not a duration")]
	InvalidDuration {
		operator: String,
		parameter: String,
		text: String,
	},

	#[error("parameter '{parameter}' of {operator} names the column '{column}', which its input does not have")]
	ColumnNotFound {
		operator: String,
		parameter: String,
		column: String,
		columns: Vec<String>,
	},
}

impl IntoDiagnostic for FlowParameterError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			FlowParameterError::Unknown {
				operator,
				parameter,
				known,
			} => flow_parameter_unknown(&operator, &parameter, &known),
			FlowParameterError::WrongKind {
				operator,
				parameter,
				expected,
				found,
			} => flow_parameter_wrong_kind(&operator, &parameter, expected, &found),
			FlowParameterError::Missing {
				operator,
				parameter,
				expected,
			} => flow_parameter_missing(&operator, &parameter, expected),
			FlowParameterError::InvalidDuration {
				operator,
				parameter,
				text,
			} => flow_parameter_invalid_duration(&operator, &parameter, &text),
			FlowParameterError::ColumnNotFound {
				operator,
				parameter,
				column,
				columns,
			} => flow_parameter_column_not_found(&operator, &parameter, &column, &columns),
		}
	}
}

impl From<FlowParameterError> for ValueError {
	fn from(err: FlowParameterError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
