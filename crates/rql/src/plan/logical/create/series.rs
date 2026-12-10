// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::series::SeriesColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::{
	ringbuffer::EvictionVisibility,
	series::{SeriesKey, TimestampPrecision},
};
use reifydb_rql_frontend::ast::ast::{
	column::AstColumnProperty, create_object::AstCreateSeries, create_view::AstTimestampPrecision,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{
		Compiler, LogicalPlan,
		create::{
			column_saturation_property, node::CreateSeriesNode, reject_column_default,
			reject_dictionary_on_decimal, reject_digest_partition_columns,
		},
		reserved::reject_reserved_column_name,
		time_domain::{TimeDeclaration, resolve_declared_source_time},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_series(
		&self,
		ast: AstCreateSeries<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let mut columns: Vec<SeriesColumnToCreate> = vec![];

		let series_ns_segments: Vec<&str> = ast.series.namespace.iter().map(|n| n.text()).collect();

		for col in ast.columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			let constraint = convert_data_type_with_constraints(&col.ty)?;
			let column_type = constraint.get_type();

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);

			let mut dictionary_id = None;
			let mut properties = vec![];

			for property in &col.properties {
				match property {
					AstColumnProperty::AutoIncrement => {
						return Err(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: "a series column without auto_increment"
									.to_string(),
							},
							message: "auto_increment is not supported on series columns"
								.to_string(),
							fragment: col.name.to_owned(),
						}
						.into());
					}
					AstColumnProperty::Dictionary(dict_ident) => {
						let dict_ns_segments: Vec<&str> = if dict_ident.namespace.is_empty() {
							series_ns_segments.clone()
						} else {
							dict_ident.namespace.iter().map(|n| n.text()).collect()
						};
						let dict_name = dict_ident.name.text();

						let Some(namespace) = self
							.catalog
							.find_namespace_by_segments(tx, &dict_ns_segments)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Dictionary,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						let Some(dictionary) = self.catalog.find_dictionary_by_name(
							tx,
							namespace.id(),
							dict_name,
						)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Dictionary,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						reject_dictionary_on_decimal(
							col.name.text(),
							&column_type,
							col.name.to_owned(),
						)?;

						if column_type != dictionary.value_type {
							return Err(CatalogError::DictionaryTypeMismatch {
								column: col.name.text().to_string(),
								column_type,
								dictionary: dict_name.to_string(),
								dictionary_value_type: dictionary.value_type,
								fragment: col.name.to_owned(),
							}
							.into());
						}

						dictionary_id = Some(dictionary.id);
					}
					AstColumnProperty::Saturation(value) => {
						properties.push(column_saturation_property(value)?)
					}
					AstColumnProperty::Default(value) => return Err(reject_column_default(value)),
				}
			}

			columns.push(SeriesColumnToCreate {
				name,
				fragment,
				constraint,
				properties,
				dictionary_id,
			});
		}

		let key_fragment = ast.key.expect("key is required by parser");
		let key_column_name = key_fragment.text().to_string();

		let key_col = columns.iter().find(|c| c.name.text() == key_column_name.as_str());
		let key_col = match key_col {
			Some(c) => c,
			None => {
				return Err(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: format!(
							"key column '{}' to be a declared column",
							key_column_name
						),
					},
					message: format!(
						"key column '{}' is not declared in the column list",
						key_column_name
					),
					fragment: key_fragment.to_owned(),
				}
				.into());
			}
		};

		let key_type = key_col.constraint.get_type();
		if key_col.constraint.is_optional() {
			return Err(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "datetime or integer type for key column".to_string(),
				},
				message: format!(
					"key column '{}' has type {}, but only datetime and integer types are allowed as series keys",
					key_column_name,
					TypeSpec::optional(key_type)
				),
				fragment: key_fragment.to_owned(),
			}
			.into());
		}
		let key = match key_type {
			ValueType::DateTime => {
				let precision = match ast.precision {
					Some(AstTimestampPrecision::Second) => TimestampPrecision::Second,
					Some(AstTimestampPrecision::Millisecond) => TimestampPrecision::Millisecond,
					Some(AstTimestampPrecision::Microsecond) => TimestampPrecision::Microsecond,
					Some(AstTimestampPrecision::Nanosecond) => TimestampPrecision::Nanosecond,
					None => TimestampPrecision::Millisecond,
				};
				SeriesKey::DateTime {
					column: key_column_name,
					precision,
				}
			}
			ValueType::Int8
			| ValueType::Int16
			| ValueType::Int32
			| ValueType::Int64
			| ValueType::Int128
			| ValueType::Uint8
			| ValueType::Uint16
			| ValueType::Uint32
			| ValueType::Uint64
			| ValueType::Uint128 => {
				if ast.precision.is_some() {
					return Err(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "no precision for integer key columns".to_string(),
						},
						message: "precision can only be specified for datetime key columns"
							.to_string(),
						fragment: key_fragment.to_owned(),
					}
					.into());
				}
				SeriesKey::Integer {
					column: key_column_name,
				}
			}
			_ => {
				return Err(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "datetime or integer type for key column".to_string(),
					},
					message: format!(
						"key column '{}' has type {:?}, but only datetime and integer types are allowed as series keys",
						key_column_name, key_type
					),
					fragment: key_fragment.to_owned(),
				}
				.into());
			}
		};

		if key_col.dictionary_id.is_some() {
			return Err(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a series key column without a dictionary".to_string(),
				},
				message: "a series key cannot use a dictionary".to_string(),
				fragment: key_fragment.to_owned(),
			}
			.into());
		}

		let partition_by: Vec<String> = ast.partition_by.iter().map(|s| s.to_string()).collect();
		for pb_col in &partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: series_ns_segments.join("::"),
					name: pb_col.clone(),
					fragment: Fragment::internal(pb_col.as_str()),
				}
				.into());
			}
		}
		reject_digest_partition_columns(
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type())),
			&partition_by,
		)?;

		let row_ttl =
			ast.settings.as_ref().and_then(|s| s.ttl.as_ref()).map(|t| t.duration.fragment.to_owned());

		let (ttl, persistent, ttl_eviction) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
				settings.ttl_eviction,
			),
			None => (None, true, EvictionVisibility::Silent),
		};

		let time = resolve_declared_source_time(
			&TimeDeclaration::from(&ast.time_declaration),
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type(), c.dictionary_id.is_some())),
			row_ttl,
		)?;

		Ok(LogicalPlan::CreateSeries(CreateSeriesNode {
			series: ast.series,
			columns,
			tag: ast.tag,
			key,
			partition_by,
			ttl,
			persistent,
			ttl_eviction,
			time,
			encoding: ast.column.and_then(|c| c.encoding),
		}))
	}
}
