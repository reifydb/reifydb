// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod cast;
mod encoding;
mod kind;
mod number;
mod operator;
mod param;
pub mod query;
mod temporal;

use crate::error::{
	Diagnostic, IntoDiagnostic, TypeError,
	diagnostic::{
		cast::{
			array_conversion, blob_encoding, constraint_violation, empty_boolean_value,
			invalid_boolean_format, invalid_number_boolean, invalid_uuid4_format, invalid_uuid7_format,
			unsupported_cast, utf8_conversion,
		},
		encoding::{
			column_read, depth_max_exceeded, dictionary_capacity_exceeded, serde_deserialize,
			serde_keycode, serde_serialize, type_name_too_long, type_too_large,
		},
		kind::{ast, function, procedure, runtime},
		number::{
			decimal_precision_invalid, decimal_scale_exceeds_precision, integer_conversion,
			integer_precision_loss, invalid_number_format, nan_not_allowed, number_out_of_range,
		},
		operator::{
			binary_operator_not_applicable, division_by_zero, logical_operator_not_applicable,
			text_too_large,
		},
		param::{param_missing, param_out_of_range, param_type_mismatch, param_undeclared},
		temporal::temporal,
	},
};

impl IntoDiagnostic for TypeError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			TypeError::LogicalOperatorNotApplicable {
				operator,
				operand_category,
				fragment,
			} => logical_operator_not_applicable(operator, operand_category, fragment),
			TypeError::BinaryOperatorNotApplicable {
				operator,
				left,
				right,
				fragment,
			} => binary_operator_not_applicable(operator, left, right, fragment),
			TypeError::UnsupportedCast {
				from,
				to,
				fragment,
			} => unsupported_cast(from, to, fragment),
			TypeError::ConstraintViolation {
				kind,
				message,
				fragment,
			} => constraint_violation(kind, message, fragment),
			TypeError::InvalidNumberFormat {
				target,
				fragment,
			} => invalid_number_format(target, fragment),
			TypeError::NumberOutOfRange {
				target,
				fragment,
				descriptor,
			} => number_out_of_range(target, fragment, descriptor),
			TypeError::DivisionByZero {
				target,
				fragment,
			} => division_by_zero(target, fragment),
			TypeError::NanNotAllowed => nan_not_allowed(),
			TypeError::IntegerPrecisionLoss {
				object_type,
				target,
				fragment,
			} => integer_precision_loss(object_type, target, fragment),
			TypeError::DecimalScaleExceedsPrecision {
				scale,
				precision,
				fragment,
			} => decimal_scale_exceeds_precision(scale, precision, fragment),
			TypeError::DecimalPrecisionInvalid {
				precision,
			} => decimal_precision_invalid(precision),
			TypeError::InvalidBooleanFormat {
				fragment,
			} => invalid_boolean_format(fragment),
			TypeError::EmptyBooleanValue {
				fragment,
			} => empty_boolean_value(fragment),
			TypeError::InvalidNumberBoolean {
				fragment,
			} => invalid_number_boolean(fragment),
			TypeError::Temporal {
				kind,
				message,
				fragment,
			} => temporal(kind, message, fragment),
			TypeError::InvalidUuid4Format {
				fragment,
			} => invalid_uuid4_format(fragment),
			TypeError::InvalidUuid7Format {
				fragment,
			} => invalid_uuid7_format(fragment),
			TypeError::BlobEncoding {
				kind,
				message,
				fragment,
			} => blob_encoding(kind, message, fragment),
			TypeError::SerdeDeserialize {
				message,
			} => serde_deserialize(message),
			TypeError::SerdeSerialize {
				message,
			} => serde_serialize(message),
			TypeError::SerdeKeycode {
				message,
			} => serde_keycode(message),
			TypeError::TextTooLarge {
				max,
				fragment,
			} => text_too_large(max, fragment),
			TypeError::TypeNameTooLong {
				max,
				fragment,
			} => type_name_too_long(max, fragment),
			TypeError::TypeTooLarge {
				max,
				fragment,
			} => type_too_large(max, fragment),
			TypeError::MaxDepthExceeded => depth_max_exceeded(),
			TypeError::ArrayConversion {
				message,
			} => array_conversion(message),
			TypeError::Utf8Conversion {
				message,
			} => utf8_conversion(message),
			TypeError::IntegerConversion {
				message,
			} => integer_conversion(message),
			TypeError::ColumnRead {
				column_type,
				target,
				reason,
			} => column_read(column_type, target, reason),
			TypeError::ParamMissing {
				operator,
				key,
				expected,
			} => param_missing(operator, key, expected),
			TypeError::ParamTypeMismatch {
				operator,
				key,
				expected,
				found,
			} => param_type_mismatch(operator, key, expected, found),
			TypeError::ParamOutOfRange {
				operator,
				key,
				value,
				target,
			} => param_out_of_range(operator, key, value, target),
			TypeError::ParamUndeclared {
				operator,
				key,
			} => param_undeclared(operator, key),
			TypeError::DictionaryCapacityExceeded {
				id_type,
				value,
				value_max,
			} => dictionary_capacity_exceeded(id_type, value, value_max),
			TypeError::Function {
				kind,
				message,
				fragment,
			} => function(kind, message, fragment),
			TypeError::Ast {
				kind,
				message,
				fragment,
			} => ast(kind, message, fragment),
			TypeError::Runtime {
				kind,
				message,
			} => runtime(kind, message),
			TypeError::Procedure {
				kind,
				message,
				fragment,
			} => procedure(kind, message, fragment),
		}
	}
}
