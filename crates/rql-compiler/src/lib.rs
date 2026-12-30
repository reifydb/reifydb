// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::internal_error;
use reifydb_rql_syntax::{
	ast::ast::{
		column::{AstType, AstTypeParameter},
		query::AstLiteral,
	},
	diagnostic::AstError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::{Constraint, TypeConstraint, precision::Precision, scale::Scale},
		digest::{Digest, DigestError, literal::parse_accuracy},
		value_type::{ValueType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

pub mod compiler;
pub(crate) mod duration;
pub mod error;
pub mod expression;
pub mod fingerprint;
pub mod optimize;
pub mod plan;

pub(crate) fn convert_data_type(ast: &Fragment) -> Result<ValueType, ValueError> {
	Ok(match ast.text().to_ascii_lowercase().as_str() {
		"bool" => ValueType::Bool,
		"float32" => ValueType::Float32,
		"float64" => ValueType::Float64,
		"int8" => ValueType::Int8,
		"int16" => ValueType::Int16,
		"int32" => ValueType::Int32,
		"int64" => ValueType::Int64,
		"int128" => ValueType::Int128,
		"uint8" => ValueType::Uint8,
		"uint16" => ValueType::Uint16,
		"uint32" => ValueType::Uint32,
		"uint64" => ValueType::Uint64,
		"uint128" => ValueType::Uint128,
		"utf8" => ValueType::Utf8,
		"date" => ValueType::Date,
		"datetime" => ValueType::DateTime,
		"time" => ValueType::Time,
		"duration" => ValueType::Duration,
		"uuid4" => ValueType::Uuid4,
		"uuid7" => ValueType::Uuid7,
		"identityid" => ValueType::IdentityId,
		"blob" => ValueType::Blob,
		"decimal" => ValueType::DECIMAL,
		_ => {
			return Err(AstError::UnrecognizedType {
				fragment: ast.to_owned(),
			}
			.into());
		}
	})
}

pub(crate) fn convert_data_type_with_constraints(ast: &AstType) -> Result<TypeConstraint, ValueError> {
	match ast {
		AstType::Named(name) if is_digest(name) => Err(AstError::DigestAccuracyMissing {
			fragment: name.to_owned(),
		}
		.into()),
		AstType::Named(name) => {
			let base_type = convert_data_type(name)?;
			Ok(TypeConstraint::of(base_type))
		}
		AstType::Parameterized {
			name,
			params,
		} if is_digest(name) => Ok(TypeConstraint::of(convert_digest_type(name, params)?)),
		AstType::Parameterized {
			name,
			params,
		} => {
			let base_type = convert_data_type(name)?;

			Ok(match (base_type.clone(), params.as_slice()) {
				(ValueType::Utf8, [AstTypeParameter::Literal(AstLiteral::Number(n))])
				| (ValueType::Blob, [AstTypeParameter::Literal(AstLiteral::Number(n))]) => {
					let Ok(bytes_max) = n.value().parse::<u32>() else {
						return Err(AstError::UnsupportedTypeParameters {
							fragment: name.to_owned(),
						}
						.into());
					};
					TypeConstraint::with_constraint(
						base_type,
						Constraint::BytesMax(bytes_max.into()),
					)
				}
				(
					ValueType::Decimal {
						..
					},
					[
						AstTypeParameter::Literal(AstLiteral::Number(p)),
						AstTypeParameter::Literal(AstLiteral::Number(s)),
					],
				) => {
					let precision = parse_precision(p.value())?;
					let scale = Scale::try_new_with_precision(
						parse_type_parameter(s.value())?,
						precision,
					)?;
					TypeConstraint::of(ValueType::decimal(precision, scale))
				}
				_ => {
					return Err(AstError::UnsupportedTypeParameters {
						fragment: name.to_owned(),
					}
					.into());
				}
			})
		}
		AstType::Optional(inner) => {
			if let AstType::Optional(nested) = inner.as_ref() {
				return Err(AstError::NestedOption {
					fragment: nested.name_fragment().to_owned(),
				}
				.into());
			}
			let inner_tc = convert_data_type_with_constraints(inner)?;
			let base_type = inner_tc.get_type();
			Ok(TypeConstraint::constrained(base_type, inner_tc.constraint().clone()).optional_if(true))
		}
		AstType::Qualified {
			name,
			..
		} => Err(AstError::UnrecognizedType {
			fragment: name.to_owned(),
		}
		.into()),
	}
}

fn parse_number_literal(s: &str) -> Result<usize, ValueError> {
	s.parse::<usize>().map_err(|_| internal_error!("Invalid number literal: {}", s))
}

fn parse_type_parameter(s: &str) -> Result<u8, ValueError> {
	Ok(u8::try_from(parse_number_literal(s)?).unwrap_or(u8::MAX))
}

fn parse_precision(s: &str) -> Result<Precision, ValueError> {
	Precision::try_new(parse_type_parameter(s)?)
}

pub(crate) fn convert_procedure_param_type(ast: &AstType) -> Result<TypeConstraint, ValueError> {
	match ast {
		AstType::Named(name) if is_list(name) => Err(AstError::ListItemMissing {
			fragment: name.to_owned(),
		}
		.into()),
		AstType::Parameterized {
			name,
			params,
		} if is_list(name) => Ok(TypeConstraint::of(convert_list_type(name, params)?)),
		_ => convert_data_type_with_constraints(ast),
	}
}

fn is_list(name: &Fragment) -> bool {
	name.text().eq_ignore_ascii_case("list")
}

fn convert_list_type(name: &Fragment, params: &[AstTypeParameter]) -> Result<ValueType, ValueError> {
	let item = match params {
		[] => {
			return Err(AstError::ListItemMissing {
				fragment: name.to_owned(),
			}
			.into());
		}
		[item] => item,
		[_, extra, ..] => {
			return Err(AstError::ListTooManyParameters {
				fragment: extra.fragment().to_owned(),
			}
			.into());
		}
	};

	let AstTypeParameter::Type(item_type) = item else {
		return Err(AstError::ListItemNotAType {
			fragment: item.fragment().to_owned(),
		}
		.into());
	};
	let item_constraint = convert_procedure_param_type(item_type)?;
	if item_constraint.constraint().is_some() {
		return Err(AstError::ListItemConstrained {
			fragment: item_type.name_fragment().to_owned(),
		}
		.into());
	}

	let item = TypeSpec {
		value_type: item_constraint.get_type(),
		optional: item_constraint.is_optional(),
	};
	if !item.value_type.is_key_type() {
		return Err(AstError::ListItemNotScalar {
			fragment: item_type.name_fragment().to_owned(),
		}
		.into());
	}
	Ok(ValueType::list(item))
}

fn is_digest(name: &Fragment) -> bool {
	name.text().eq_ignore_ascii_case("digest")
}

fn convert_digest_type(name: &Fragment, params: &[AstTypeParameter]) -> Result<ValueType, ValueError> {
	let (input, accuracy) = match params {
		[] => {
			return Err(AstError::DigestAccuracyMissing {
				fragment: name.to_owned(),
			}
			.into());
		}
		[input] => {
			return Err(AstError::DigestAccuracyMissing {
				fragment: input.fragment().to_owned(),
			}
			.into());
		}
		[input, accuracy] => (input, accuracy),
		[_, _, extra, ..] => {
			return Err(AstError::DigestTooManyParameters {
				fragment: extra.fragment().to_owned(),
			}
			.into());
		}
	};

	let AstTypeParameter::Type(input_type) = input else {
		return Err(AstError::DigestInputNotAType {
			fragment: input.fragment().to_owned(),
		}
		.into());
	};
	let input_constraint = convert_data_type_with_constraints(input_type)?;
	if input_constraint.constraint().is_some() {
		return Err(AstError::UnsupportedTypeParameters {
			fragment: input_type.name_fragment().to_owned(),
		}
		.into());
	}
	if input_constraint.is_optional() {
		return Err(AstError::DigestInputTypeUnsupported {
			inner: TypeSpec::optional(input_constraint.get_type()),
			fragment: input_type.name_fragment().to_owned(),
		}
		.into());
	}

	let accuracy_fragment = accuracy.fragment().to_owned();
	let accuracy = match accuracy {
		AstTypeParameter::Literal(AstLiteral::Number(number)) => parse_accuracy(number.value()),
		_ => Err(DigestError::AccuracyNotANumber),
	}
	.map_err(|failure| match failure {
		DigestError::AccuracyOutOfRange => AstError::DigestAccuracyOutOfRange {
			fragment: accuracy_fragment,
		}
		.into(),
		DigestError::AccuracyNotWholePpm => AstError::DigestAccuracyNotWholePpm {
			fragment: accuracy_fragment,
		}
		.into(),
		DigestError::AccuracyNotANumber => AstError::DigestAccuracyNotANumber {
			fragment: accuracy_fragment,
		}
		.into(),
		other => internal_error!("digest accuracy parse failed: {}", other),
	})?;

	let inner = ScalarType::try_from(&input_constraint.get_type()).map_err(|refused| {
		ValueError::from(AstError::DigestInputTypeUnsupported {
			inner: TypeSpec::bare(refused.0),
			fragment: input_type.name_fragment().to_owned(),
		})
	})?;
	Digest::new(inner, accuracy).map_err(|failure| match failure {
		DigestError::UnsupportedInnerType {
			inner,
		} => AstError::DigestInputTypeUnsupported {
			inner: TypeSpec::bare(inner.value_type()),
			fragment: input_type.name_fragment().to_owned(),
		}
		.into(),
		other => internal_error!("digest type check failed: {}", other),
	})?;

	Ok(ValueType::digest(inner, accuracy))
}

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};
use reifydb_value::error::ValueError;

pub struct RqlCompilerVersion;

impl HasVersion for RqlCompilerVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "ReifyDB Query Language planner module".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
