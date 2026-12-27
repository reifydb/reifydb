// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod into_diagnostic;

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use reifydb_value::{
	error::{IntoDiagnostic, ValueError},
	fragment::Fragment,
	value::value_type::type_spec::TypeSpec,
};

#[derive(Debug, Clone, PartialEq)]
pub enum OperationKind {
	Sort,
	Map,
	Extend,
	Patch,
	Apply,
	Aggregate,
	AggregateBy,
	Returning,
}

impl Display for OperationKind {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			OperationKind::Sort => f.write_str("SORT"),
			OperationKind::Map => f.write_str("MAP"),
			OperationKind::Extend => f.write_str("EXTEND"),
			OperationKind::Patch => f.write_str("PATCH"),
			OperationKind::Apply => f.write_str("APPLY"),
			OperationKind::Aggregate => f.write_str("AGGREGATE"),
			OperationKind::AggregateBy => f.write_str("AGGREGATE BY"),
			OperationKind::Returning => f.write_str("RETURNING"),
		}
	}
}

#[derive(Debug, thiserror::Error)]
pub enum AstError {
	#[error("tokenizer error: {message}")]
	TokenizeError {
		message: String,
	},

	#[error("Unexpected end of file")]
	UnexpectedEof,

	#[error("unexpected token: expected `identifier`")]
	ExpectedIdentifier {
		fragment: Fragment,
	},

	#[error("Unexpected token: expected {expected}")]
	UnexpectedToken {
		expected: String,
		fragment: Fragment,
	},

	#[error("Unsupported token")]
	UnsupportedToken {
		fragment: Fragment,
	},

	#[error("cannot find type")]
	UnrecognizedType {
		fragment: Fragment,
	},

	#[error("unsupported type parameters")]
	UnsupportedTypeParameters {
		fragment: Fragment,
	},

	#[error("unsupported query syntax: {node_type}")]
	UnsupportedAstNode {
		node_type: String,
		fragment: Fragment,
	},

	#[error("maximum nesting depth exceeded")]
	MaxDepthExceeded {
		fragment: Fragment,
	},

	#[error("too many statements")]
	TooManyStatements {
		fragment: Fragment,
	},

	#[error("digest not supported for {inner}")]
	DigestInputTypeUnsupported {
		inner: TypeSpec,
		fragment: Fragment,
	},

	#[error("accuracy must be between 0.001 and 0.1")]
	DigestAccuracyOutOfRange {
		fragment: Fragment,
	},

	#[error("accuracy must be a whole number of parts per million")]
	DigestAccuracyNotWholePpm {
		fragment: Fragment,
	},

	#[error("accuracy must be a number")]
	DigestAccuracyNotANumber {
		fragment: Fragment,
	},

	#[error("digest needs an input type and an accuracy")]
	DigestAccuracyMissing {
		fragment: Fragment,
	},

	#[error("digest takes an input type and an accuracy only")]
	DigestTooManyParameters {
		fragment: Fragment,
	},

	#[error("digest input must be a type")]
	DigestInputNotAType {
		fragment: Fragment,
	},

	#[error("Option cannot wrap another Option")]
	NestedOption {
		fragment: Fragment,
	},

	#[error("list needs an item type")]
	ListItemMissing {
		fragment: Fragment,
	},

	#[error("list takes one item type only")]
	ListTooManyParameters {
		fragment: Fragment,
	},

	#[error("list item must be a type")]
	ListItemNotAType {
		fragment: Fragment,
	},

	#[error("list item must be a scalar type")]
	ListItemNotScalar {
		fragment: Fragment,
	},

	#[error("list item cannot carry a constraint")]
	ListItemConstrained {
		fragment: Fragment,
	},

	#[error("TAKE operator requires non-negative value")]
	TakeNegativeValue {
		fragment: Fragment,
	},

	#[error("{kind} requires curly braces")]
	OperatorMissingBraces {
		kind: OperationKind,
		fragment: Fragment,
	},

	#[error("WITH key `{key}` is given more than once")]
	OperatorWithDuplicateKey {
		key: String,
		fragment: Fragment,
	},

	#[error("UPDATE requires an assignments block")]
	UpdateMissingAssignmentsBlock {
		fragment: Fragment,
	},

	#[error("UPDATE assignments block cannot be empty")]
	UpdateEmptyAssignmentsBlock {
		fragment: Fragment,
	},

	#[error("UPDATE requires a FILTER clause")]
	UpdateMissingFilterClause {
		fragment: Fragment,
	},

	#[error("DELETE requires a target table")]
	DeleteMissingTarget {
		fragment: Fragment,
	},

	#[error("DELETE requires a FILTER clause")]
	DeleteMissingFilterClause {
		fragment: Fragment,
	},

	#[error("INSERT requires a target table")]
	InsertMissingTarget {
		fragment: Fragment,
	},

	#[error("INSERT requires a data source")]
	InsertMissingSource {
		fragment: Fragment,
	},

	#[error("unknown INSERT WITH option `{option}`")]
	InsertWithUnknownOption {
		fragment: Fragment,
		option: String,
	},

	#[error("duplicate INSERT WITH option `{option}`")]
	InsertWithDuplicateOption {
		fragment: Fragment,
		option: String,
	},
}

impl From<AstError> for ValueError {
	fn from(err: AstError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
