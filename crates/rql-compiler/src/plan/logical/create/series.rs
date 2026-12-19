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
use reifydb_rql_syntax::ast::ast::{create_object::AstCreateSeries, create_view::AstTimestampPrecision};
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
			catalog_partition_by, column::ColumnOwner, node::CreateSeriesNode,
			reject_unsupported_partition_columns,
		},
		reserved::reject_reserved_column_name,
		syntax,
		time_domain::{TimeDeclaration, resolve_declared_series_time},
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

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);
			let settings =
				self.column_settings(tx, &col, constraint, &series_ns_segments, ColumnOwner::Series)?;

			columns.push(SeriesColumnToCreate {
				name,
				fragment,
				constraint: settings.constraint,
				properties: settings.properties,
				dictionary_id: settings.dictionary_id,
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

		let partition_by = catalog_partition_by(&ast.partition_by);
		for pb_col in &ast.partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.name.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: series_ns_segments.join("::"),
					name: pb_col.name.clone(),
					fragment: Fragment::internal(pb_col.name.as_str()),
				}
				.into());
			}
		}
		reject_unsupported_partition_columns(
			columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
			&ast.partition_by,
		)?;

		let row_ttl =
			ast.settings.as_ref().and_then(|s| s.ttl.as_ref()).map(|t| t.duration.fragment.to_owned());

		let (ttl, persistent, ttl_eviction) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
				syntax::eviction_visibility(settings.ttl_eviction),
			),
			None => (None, true, EvictionVisibility::Silent),
		};

		let time = resolve_declared_series_time(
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
