// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::value::{constraint::arg_count::ArgCount, dictionary::capacity::DictionaryCapacity};

pub mod diagnostic;
pub mod r#macro;
pub mod render;
pub mod util;

mod conversion;
mod diagnostic_impl;
mod kind_impl;

use crate::{
	fragment::Fragment,
	value::value_type::{ValueType, name_length::TypeNameLength, size::TypeSize},
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperatorChainEntry {
	pub node_id: u64,
	pub operator_name: String,
	pub operator_version: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Diagnostic {
	pub code: String,
	pub rql: Option<String>,
	pub message: String,
	pub column: Option<DiagnosticColumn>,
	pub fragment: Fragment,
	pub label: Option<String>,
	pub help: Option<String>,
	pub notes: Vec<String>,
	pub cause: Option<Box<Diagnostic>>,

	pub operator_chain: Option<Vec<OperatorChainEntry>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiagnosticColumn {
	pub name: String,
	pub r#type: ValueType,
}

pub trait IntoDiagnostic {
	fn into_diagnostic(self) -> Diagnostic;
}

#[derive(Debug, Clone, PartialEq)]
pub enum UnaryOp {
	Not,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BinaryOp {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
	Equal,
	NotEqual,
	LessThan,
	LessThanEqual,
	GreaterThan,
	GreaterThanEqual,
	Between,
}

#[derive(Debug, Clone, PartialEq)]
pub enum LogicalOp {
	Not,
	And,
	Or,
	Xor,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OperandCategory {
	Number,
	Text,
	Temporal,
	Uuid,
	Other(ValueType),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColumnReadReason {
	WrongType,
	DoesNotFit,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ConstraintKind {
	Utf8BytesMax {
		actual: usize,
		max: usize,
	},
	BlobBytesMax {
		actual: usize,
		max: usize,
	},
	DecimalPrecision {
		actual: u8,
		max: u8,
	},
	DecimalScale {
		actual: u8,
		max: u8,
	},
	NoneNotAllowed {
		column_type: ValueType,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum TemporalKind {
	InvalidDateFormat,
	InvalidDateTimeFormat,
	InvalidTimeFormat,
	InvalidDurationFormat,
	InvalidYear,
	InvalidTimeComponentFormat {
		component: String,
	},
	InvalidMonth,
	InvalidDay,
	InvalidHour,
	InvalidMinute,
	InvalidSecond,
	InvalidFractionalSeconds,
	InvalidDateValues,
	InvalidTimeValues,
	InvalidDurationCharacter,
	IncompleteDurationSpecification,
	InvalidUnitInContext {
		unit: char,
		in_time_part: bool,
	},
	InvalidDurationComponentValue {
		unit: char,
	},
	UnrecognizedTemporalPattern,
	EmptyDateComponent,
	EmptyTimeComponent,
	DuplicateDurationComponent {
		component: char,
	},
	OutOfOrderDurationComponent {
		component: char,
	},
	DateTimeOutOfRange,
	DateTimeOverflow {
		message: String,
	},
	DurationOverflow {
		message: String,
	},
	DurationMixedSign {
		days: i32,
		nanos: i64,
	},
	TimeOverflow {
		message: String,
	},
	DateOverflow {
		message: String,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum BlobEncodingKind {
	InvalidHex,
	InvalidBase64,
	InvalidBase64Url,
	InvalidBase58,
	InvalidUtf8Sequence {
		error: String,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstErrorKind {
	TokenizeError {
		message: String,
	},
	InvalidColumnProperty,
	InvalidPolicy,
	UnexpectedToken {
		expected: String,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum ProcedureErrorKind {
	UndefinedProcedure {
		name: String,
	},

	NoRegisteredImplementation {
		name: String,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeErrorKind {
	VariableNotFound {
		fragment: Fragment,
	},
	VariableIsDataframe {
		name: String,
	},
	VariableIsClosure {
		fragment: Fragment,
	},
	VariableIsImmutable {
		name: String,
	},
	MaxIterationsExceeded {
		limit: usize,
	},
	FieldNotFound {
		variable: String,
		field: String,
		available: Vec<String>,
	},
	AppendTargetNotFrame {
		name: String,
	},
	AppendColumnMismatch {
		name: String,
		existing: Vec<String>,
		incoming: Vec<String>,
		fragment: Fragment,
	},
	ExpectedSingleColumn {
		actual: usize,
	},
	ConditionalBranchMismatch {
		expected: Vec<String>,
		actual: Vec<String>,
		fragment: Fragment,
	},
	ColumnLengthMismatch {
		left: usize,
		right: usize,
		fragment: Fragment,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum FunctionErrorKind {
	ArityMismatch {
		expected: usize,
		actual: usize,
	},
	TooManyArguments {
		args_max: ArgCount,
		actual: usize,
	},
}

#[derive(Debug, thiserror::Error)]
pub enum TypeError {
	#[error("Cannot apply {operator} operator to {operand_category}")]
	LogicalOperatorNotApplicable {
		operator: LogicalOp,
		operand_category: OperandCategory,
		fragment: Fragment,
	},

	#[error("Cannot apply '{operator}' operator to {left} and {right}")]
	BinaryOperatorNotApplicable {
		operator: BinaryOp,
		left: ValueType,
		right: ValueType,
		fragment: Fragment,
	},

	#[error("unsupported cast from {from} to {to}")]
	UnsupportedCast {
		from: ValueType,
		to: ValueType,
		fragment: Fragment,
	},

	#[error("{message}")]
	ConstraintViolation {
		kind: ConstraintKind,
		message: String,
		fragment: Fragment,
	},

	#[error("invalid number format")]
	InvalidNumberFormat {
		target: ValueType,
		fragment: Fragment,
	},

	#[error("number out of range")]
	NumberOutOfRange {
		target: ValueType,
		fragment: Fragment,
		descriptor: Option<NumberOutOfRangeDescriptor>,
	},

	#[error("division by zero")]
	DivisionByZero {
		target: ValueType,
		fragment: Fragment,
	},

	#[error("NaN not allowed")]
	NanNotAllowed,

	#[error("too large for precise float conversion")]
	IntegerPrecisionLoss {
		object_type: ValueType,
		target: ValueType,
		fragment: Fragment,
	},

	#[error("decimal scale exceeds precision")]
	DecimalScaleExceedsPrecision {
		scale: u8,
		precision: u8,
		fragment: Fragment,
	},

	#[error("invalid decimal precision")]
	DecimalPrecisionInvalid {
		precision: u8,
	},

	#[error("invalid boolean format")]
	InvalidBooleanFormat {
		fragment: Fragment,
	},

	#[error("empty boolean value")]
	EmptyBooleanValue {
		fragment: Fragment,
	},

	#[error("invalid boolean")]
	InvalidNumberBoolean {
		fragment: Fragment,
	},

	#[error("{message}")]
	Temporal {
		kind: TemporalKind,
		message: String,
		fragment: Fragment,
	},

	#[error("invalid UUID v4 format")]
	InvalidUuid4Format {
		fragment: Fragment,
	},

	#[error("invalid UUID v7 format")]
	InvalidUuid7Format {
		fragment: Fragment,
	},

	#[error("{message}")]
	BlobEncoding {
		kind: BlobEncodingKind,
		message: String,
		fragment: Fragment,
	},

	#[error("Serde deserialization error: {message}")]
	SerdeDeserialize {
		message: String,
	},

	#[error("Serde serialization error: {message}")]
	SerdeSerialize {
		message: String,
	},

	#[error("Keycode serialization error: {message}")]
	SerdeKeycode {
		message: String,
	},

	#[error("the text would be larger than {max} bytes")]
	TextTooLarge {
		max: usize,
		fragment: Fragment,
	},

	#[error("the name inside a type is longer than {} bytes", max.bytes())]
	TypeNameTooLong {
		max: TypeNameLength,
		fragment: Fragment,
	},

	#[error("a type is larger than {} bytes", max.bytes())]
	TypeTooLarge {
		max: TypeSize,
		fragment: Fragment,
	},

	#[error("maximum nesting depth exceeded")]
	MaxDepthExceeded,

	#[error("Array conversion error: {message}")]
	ArrayConversion {
		message: String,
	},

	#[error("UTF-8 conversion error: {message}")]
	Utf8Conversion {
		message: String,
	},

	#[error("Integer conversion error: {message}")]
	IntegerConversion {
		message: String,
	},

	#[error("cannot read {column_type} as {target}: {reason}")]
	ColumnRead {
		column_type: ValueType,
		target: &'static str,
		reason: ColumnReadReason,
	},

	#[error("{operator}: required param '{key}' is missing, expected {expected}")]
	ParamMissing {
		operator: String,
		key: String,
		expected: &'static str,
	},

	#[error("{operator}: param '{key}' is {found}, expected {expected}")]
	ParamTypeMismatch {
		operator: String,
		key: String,
		expected: &'static str,
		found: ValueType,
	},

	#[error("{operator}: param '{key}' value {value} is out of range for {target}")]
	ParamOutOfRange {
		operator: String,
		key: String,
		value: String,
		target: &'static str,
	},

	#[error("dictionary entry ID {value} exceeds maximum {} for type {id_type}", .value_max.ids())]
	DictionaryCapacityExceeded {
		id_type: ValueType,
		value: u128,
		value_max: DictionaryCapacity,
	},

	#[error("{message}")]
	Function {
		kind: FunctionErrorKind,
		message: String,
		fragment: Fragment,
	},

	#[error("{message}")]
	Ast {
		kind: AstErrorKind,
		message: String,
		fragment: Fragment,
	},

	#[error("{message}")]
	Runtime {
		kind: RuntimeErrorKind,
		message: String,
	},

	#[error("{message}")]
	Procedure {
		kind: ProcedureErrorKind,
		message: String,
		fragment: Fragment,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub struct NumberOutOfRangeDescriptor {
	pub namespace: Option<String>,
	pub table: Option<String>,
	pub column: Option<String>,
	pub column_type: Option<ValueType>,
}

#[derive(Debug, PartialEq)]
pub struct ValueError(pub Box<Diagnostic>);
