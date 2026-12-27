// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod print;
mod statement;
mod token;
mod types;

use reifydb_value::error::{Diagnostic, IntoDiagnostic};

use crate::{
	diagnostic::{
		AstError,
		into_diagnostic::{
			statement::{
				delete_missing_filter_clause, delete_missing_target, insert_missing_source,
				insert_missing_target, insert_with_duplicate_option, insert_with_unknown_option,
				operator_missing_braces, operator_with_duplicate_key, update_empty_assignments_block,
				update_missing_assignments_block, update_missing_filter_clause,
			},
			token::{
				depth_max_exceeded, expected_identifier, take_negative_value, tokenize_error,
				too_many_statements, unexpected_eof, unexpected_token, unsupported_ast_node,
				unsupported_token,
			},
			types::{
				digest_accuracy_missing, digest_accuracy_not_a_number, digest_accuracy_not_whole_ppm,
				digest_accuracy_out_of_range, digest_input_not_a_type, digest_input_type_unsupported,
				digest_too_many_parameters, list_item_constrained, list_item_missing,
				list_item_not_a_type, list_item_not_scalar, list_too_many_parameters, nested_option,
				unrecognized_type, unsupported_type_parameters,
			},
		},
	},
	print::error::PrintError,
};

impl IntoDiagnostic for AstError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			AstError::TokenizeError {
				message,
			} => tokenize_error(message),
			AstError::UnexpectedEof => unexpected_eof(),
			AstError::ExpectedIdentifier {
				fragment,
			} => expected_identifier(fragment),
			AstError::UnexpectedToken {
				expected,
				fragment,
			} => unexpected_token(expected, fragment),
			AstError::UnsupportedToken {
				fragment,
			} => unsupported_token(fragment),
			AstError::UnrecognizedType {
				fragment,
			} => unrecognized_type(fragment),
			AstError::UnsupportedTypeParameters {
				fragment,
			} => unsupported_type_parameters(fragment),
			AstError::UnsupportedAstNode {
				node_type,
				fragment,
			} => unsupported_ast_node(node_type, fragment),
			AstError::MaxDepthExceeded {
				fragment,
			} => depth_max_exceeded(fragment),
			AstError::TooManyStatements {
				fragment,
			} => too_many_statements(fragment),
			AstError::DigestInputTypeUnsupported {
				inner,
				fragment,
			} => digest_input_type_unsupported(inner, fragment),
			AstError::DigestAccuracyOutOfRange {
				fragment,
			} => digest_accuracy_out_of_range(fragment),
			AstError::DigestAccuracyNotWholePpm {
				fragment,
			} => digest_accuracy_not_whole_ppm(fragment),
			AstError::DigestAccuracyNotANumber {
				fragment,
			} => digest_accuracy_not_a_number(fragment),
			AstError::DigestAccuracyMissing {
				fragment,
			} => digest_accuracy_missing(fragment),
			AstError::DigestTooManyParameters {
				fragment,
			} => digest_too_many_parameters(fragment),
			AstError::DigestInputNotAType {
				fragment,
			} => digest_input_not_a_type(fragment),
			AstError::NestedOption {
				fragment,
			} => nested_option(fragment),
			AstError::ListItemMissing {
				fragment,
			} => list_item_missing(fragment),
			AstError::ListTooManyParameters {
				fragment,
			} => list_too_many_parameters(fragment),
			AstError::ListItemNotAType {
				fragment,
			} => list_item_not_a_type(fragment),
			AstError::ListItemNotScalar {
				fragment,
			} => list_item_not_scalar(fragment),
			AstError::ListItemConstrained {
				fragment,
			} => list_item_constrained(fragment),
			AstError::TakeNegativeValue {
				fragment,
			} => take_negative_value(fragment),
			AstError::OperatorMissingBraces {
				kind,
				fragment,
			} => operator_missing_braces(kind, fragment),
			AstError::OperatorWithDuplicateKey {
				key,
				fragment,
			} => operator_with_duplicate_key(key, fragment),
			AstError::UpdateMissingAssignmentsBlock {
				fragment,
			} => update_missing_assignments_block(fragment),
			AstError::UpdateEmptyAssignmentsBlock {
				fragment,
			} => update_empty_assignments_block(fragment),
			AstError::UpdateMissingFilterClause {
				fragment,
			} => update_missing_filter_clause(fragment),
			AstError::DeleteMissingTarget {
				fragment,
			} => delete_missing_target(fragment),
			AstError::DeleteMissingFilterClause {
				fragment,
			} => delete_missing_filter_clause(fragment),
			AstError::InsertMissingTarget {
				fragment,
			} => insert_missing_target(fragment),
			AstError::InsertMissingSource {
				fragment,
			} => insert_missing_source(fragment),
			AstError::InsertWithUnknownOption {
				fragment,
				option,
			} => insert_with_unknown_option(fragment, option),
			AstError::InsertWithDuplicateOption {
				fragment,
				option,
			} => insert_with_duplicate_option(fragment, option),
		}
	}
}

impl IntoDiagnostic for PrintError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			PrintError::Unrepresentable {
				fragment,
			} => print::unrepresentable(fragment),
			PrintError::Unsupported {
				construct,
			} => print::unsupported(construct),
		}
	}
}
