// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::object::ObjectId;
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
	value::value_type::ValueType,
};

mod diagnostic;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
	#[error("column `{column}` not found in `{table_name}`")]
	BulkInsertColumnNotFound {
		fragment: Fragment,
		table_name: String,
		column: String,
	},

	#[error("too many values: expected {expected} columns, got {actual}")]
	BulkInsertTooManyValues {
		fragment: Fragment,
		expected: usize,
		actual: usize,
	},

	#[error("Result set must have a __ROW__ID__ column for UPDATE operations")]
	MissingRowNumberColumn,

	#[error("assertion failed: {message}")]
	AssertionFailed {
		fragment: Fragment,
		message: String,
		expression: Option<String>,
	},

	#[error("Cannot insert none into non-optional column {column} of type {column_type}")]
	NoneNotAllowed {
		fragment: Fragment,
		column: String,
		column_type: ValueType,
	},

	#[error("Cannot insert into series {series} without a tag")]
	SeriesTagRequired {
		fragment: Fragment,
		series: String,
		sumtype: String,
	},

	#[error("Unknown callable: {name}")]
	UnknownCallable {
		name: String,
		fragment: Fragment,
	},

	#[error("function `{name}` returned a value that cannot be cast to its declared return type {declared}")]
	ReturnTypeMismatch {
		name: String,
		declared: ValueType,
		fragment: Fragment,
		cause: Box<Diagnostic>,
	},

	#[error("Generator function '{name}' not found")]
	GeneratorNotFound {
		name: String,
		fragment: Fragment,
	},

	#[error(
		"cannot locate partitioned rows for {operation} on object {object}: query object carries no partition address"
	)]
	MissingPartitionAddress {
		object: ObjectId,
		operation: &'static str,
	},

	#[error("`{object}` declares `{column}` as its #time populator but has no such column")]
	TimePopulatorMissing {
		object: String,
		column: String,
	},

	#[error("`{object}.{column}` is the declared #time populator but holds {found} on this row")]
	TimePopulatorNotDateTime {
		object: String,
		column: String,
		found: String,
	},

	#[error("cannot update the tag of series `{series}`: the tag is part of the row key")]
	SeriesTagImmutable {
		series: String,
		fragment: Fragment,
	},

	#[error("cannot update the key column `{column}` of series `{series}`: the key is part of the row key")]
	SeriesKeyImmutable {
		series: String,
		column: String,
		fragment: Fragment,
	},

	#[error("cannot update the event-time column `{column}` of {kind} `{object}`: event time is immutable")]
	EventTimeImmutable {
		kind: &'static str,
		object: String,
		column: String,
		fragment: Fragment,
	},

	#[error("series key column `{column}` cannot store {value}")]
	SeriesKeyOutOfRange {
		column: String,
		value: String,
		fragment: Fragment,
	},

	#[error("series key column `{column}` of series `{series}` changed by a pre-insert hook")]
	SeriesKeyChangedByHook {
		series: String,
		column: String,
	},

	#[error("series `{series}` is partitioned by its key `{column}`, so an insert must give the key")]
	SeriesKeyPartitionNeedsKey {
		series: String,
		column: String,
		fragment: Fragment,
	},

	#[error("row `{column}` = {key} of series `{series}` is sealed")]
	SeriesRowSealed {
		series: String,
		column: String,
		key: String,
	},

	#[error(
		"function `{name}` needs a declared return type: its body uses {reason}, which cannot be typed at compile"
	)]
	ReturnTypeRequired {
		name: String,
		reason: String,
		fragment: Fragment,
	},
	#[error("take needs a whole number of zero or more in `${name}`")]
	TakeLimitInvalid {
		name: String,
	},

	#[error("Max call depth ({max}) exceeded")]
	CallDepthExceeded {
		max: usize,
	},

	#[error("Max dispatch depth ({max}) exceeded for event variant '{variant}'")]
	DispatchDepthExceeded {
		max: u8,
		variant: String,
	},
}

impl From<EngineError> for ValueError {
	fn from(err: EngineError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
