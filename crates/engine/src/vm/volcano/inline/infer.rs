// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeSet, HashMap};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::query::column_not_found,
	expression::AliasExpression,
	interface::{catalog::sumtype::SumType, evaluate::TargetColumn, resolved::object::ResolvedObject},
	internal_error,
	value::{
		cast::cast_scalar,
		group::common_key_type,
		rows::{typed_column, typed_rows},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::eval_constant};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{
		Value,
		decimal::arith::family_digits,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::vm::{
	exec::constant::evaluate_for_write,
	instruction::dml::series_insert::variant_tag::resolve_variant_tag,
	volcano::{
		inline::InlineRows,
		query::{QueryContext, eval_context_from_query},
	},
};

type EvaluatedColumnValues = (Vec<(Value, ValueType, Fragment)>, Option<ValueType>);
type TypedColumn = (FieldType, Vec<Value>);

impl InlineRows {
	fn shared_integer_type(mut types: Vec<ValueType>) -> ValueType {
		let rank = |ty: &ValueType| match ty {
			ValueType::Int8 | ValueType::Uint8 => 0,
			ValueType::Int16 | ValueType::Uint16 => 1,
			ValueType::Int32 | ValueType::Uint32 => 2,
			ValueType::Int64 | ValueType::Uint64 => 3,
			_ => 4,
		};
		types.sort_by_key(|ty| (rank(ty), ty.is_unsigned_integer()));
		types.dedup();
		match types.as_slice() {
			[only] => only.clone(),
			[.., second, widest] => ValueType::promote(widest.clone(), second.clone()),
			[] => ValueType::Int8,
		}
	}

	fn wider_integer(wide: ValueType, other: ValueType) -> ValueType {
		match (family_digits(&wide), family_digits(&other)) {
			(Some((wide_digits, _)), Some((other_digits, _))) if other_digits > wide_digits => other,
			_ => wide,
		}
	}

	fn widen_numeric(wide: ValueType, fractional: ValueType) -> ValueType {
		match wide {
			ValueType::Decimal {
				..
			} if matches!(fractional, ValueType::Decimal { .. }) => common_key_type(&wide, &fractional).unwrap_or(wide),
			_ if wide.is_number() => ValueType::promote(wide, fractional),
			_ => wide,
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::column_names")]
	fn collect_column_names(rows: &[Vec<AliasExpression>]) -> BTreeSet<String> {
		let mut all_columns: BTreeSet<String> = BTreeSet::new();

		for row in rows {
			for keyed_expr in row {
				let column_name = keyed_expr.alias.0.text().to_string();
				all_columns.insert(column_name);
			}
		}

		all_columns
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::row_maps")]
	fn build_row_maps(rows: &[Vec<AliasExpression>]) -> Vec<HashMap<String, &AliasExpression>> {
		let mut rows_data: Vec<HashMap<String, &AliasExpression>> = Vec::new();

		for row in rows {
			let mut row_map: HashMap<String, &AliasExpression> = HashMap::new();
			for alias_expr in row {
				let column_name = alias_expr.alias.0.text().to_string();
				row_map.insert(column_name, alias_expr);
			}
			rows_data.push(row_map);
		}

		rows_data
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::eval")]
	fn eval_column_values(
		session: &EvalContext<'_>,
		rows_data: &[HashMap<String, &AliasExpression>],
		column_name: &str,
	) -> Result<EvaluatedColumnValues, ValueError> {
		let mut all_values = Vec::new();
		let mut first_value_type: Option<ValueType> = None;

		for row_data in rows_data {
			if let Some(alias_expr) = row_data.get(column_name) {
				let eval_ctx = session.with_eval_empty();

				let (field_type, value) = eval_constant(&alias_expr.expression, &eval_ctx)?;
				let evaluated_type = field_type.value_type;
				if first_value_type.is_none() && !matches!(value, Value::None { .. }) {
					first_value_type = Some(evaluated_type.clone());
				}
				all_values.push((value, evaluated_type, alias_expr.expression.full_fragment_owned()));
			} else {
				all_values.push((Value::none(), ValueType::Any, Fragment::none()));
			}
		}

		Ok((all_values, first_value_type))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::materialize")]
	fn materialize_inferred_column(
		session: &EvalContext<'_>,
		all_values: &[(Value, ValueType, Fragment)],
		first_value_type: Option<ValueType>,
		name: &str,
	) -> Result<TypedColumn, ValueError> {
		let integers: Vec<ValueType> = all_values
			.iter()
			.filter(|(value, _, _)| !matches!(value, Value::None { .. }))
			.map(|(_, ty, _)| ty.clone())
			.collect();
		let wide_type = if !integers.is_empty() && integers.iter().all(|ty| ty.is_integer()) {
			Some(Self::shared_integer_type(integers))
		} else {
			let has_decimal = integers.iter().any(|ty| matches!(ty, ValueType::Decimal { .. }));
			first_value_type.map(|fvt| {
				let first = match fvt {
					_ if fvt.is_integer() && has_decimal => fvt,
					_ if fvt.is_integer() => ValueType::Int128,
					_ if fvt.is_floating_point() => ValueType::Float64,
					_ => fvt,
				};
				all_values
					.iter()
					.filter(|(value, _, _)| !matches!(value, Value::None { .. }))
					.map(|(_, ty, _)| ty.clone())
					.filter(|ty| {
						ty.is_floating_point()
							|| ty.is_integer() || matches!(ty, ValueType::Decimal { .. })
					})
					.fold(first, |wide, ty| match wide {
						ValueType::Decimal {
							..
						} => Self::widen_numeric(wide, ty),
						_ if ty.is_integer() && wide.is_integer() && has_decimal => {
							Self::wider_integer(wide, ty)
						}
						_ if ty.is_integer() => wide,
						_ => Self::widen_numeric(wide, ty),
					})
			})
		};

		let Some(wide) = wide_type else {
			let none_type = all_values.iter().find_map(|(value, _, _)| match value {
				Value::None {
					inner,
				} if *inner != ValueType::Any => Some(inner.clone()),
				_ => None,
			});
			let Some(none_type) = none_type else {
				return Ok((
					FieldType::optional_any(),
					all_values.iter().map(|_| Value::none()).collect(),
				));
			};
			let base = none_type;
			return Ok((
				FieldType {
					optional: true,
					..FieldType::from(base.clone())
				},
				all_values.iter().map(|_| Value::none_of(base.clone())).collect(),
			));
		};
		let mut casts = Self::cast_values(session, all_values, &wide)?;
		let values = all_values
			.iter()
			.enumerate()
			.map(|(row, (value, value_type, _))| match value {
				Value::None {
					..
				} => value.clone(),
				_ if *value_type == wide => value.clone(),
				_ => casts[row].take().unwrap_or_else(Value::none),
			})
			.collect();
		typed_column(
			Some(TypeSpec::bare(wide)),
			values,
			&|| Fragment::internal(name),
			|row, expected, found| {
				internal_error!(
					"inline column {} row {} is {}, but the column is {}",
					name,
					row,
					found,
					expected
				)
			},
		)
	}

	fn cast_values(
		session: &EvalContext<'_>,
		all_values: &[(Value, ValueType, Fragment)],
		wide: &ValueType,
	) -> Result<Vec<Option<Value>>, ValueError> {
		let mut casts: Vec<Option<Value>> = vec![None; all_values.len()];
		for (row, (value, value_type, fragment)) in all_values.iter().enumerate() {
			if matches!(value, Value::None { .. }) || value_type == wide {
				continue;
			}
			let eval_ctx = session.with_eval_empty();
			casts[row] = Some(cast_scalar(&eval_ctx, value.clone(), wide.clone(), &|| fragment.clone())?);
		}
		Ok(casts)
	}

	pub(crate) fn infer_namespace_rows(&self, ctx: &QueryContext) -> Result<(RowLayout, Vec<Row>), ValueError> {
		let all_columns = Self::collect_column_names(&self.rows);
		let rows_data = Self::build_row_maps(&self.rows);

		let session = eval_context_from_query(ctx);

		let mut columns = Vec::new();

		for column_name in all_columns {
			let (all_values, first_value_type) =
				Self::eval_column_values(&session, &rows_data, &column_name)?;

			let (field_type, values) = Self::materialize_inferred_column(
				&session,
				&all_values,
				first_value_type,
				&column_name,
			)?;
			columns.push((column_name, field_type, values));
		}

		typed_rows(columns)
	}

	pub(crate) fn source_rows(&self, ctx: &QueryContext) -> Result<(RowLayout, Vec<Row>), ValueError> {
		let source = ctx.source.as_ref().unwrap();
		let headers = self.headers.as_ref().unwrap();
		let session = eval_context_from_query(ctx);

		if let Some(unknown) = self
			.rows
			.iter()
			.flatten()
			.find(|alias| !headers.iter().any(|c| c.text() == alias.alias.0.text()))
		{
			return_error!(column_not_found(unknown.fragment.clone()));
		}

		let rows_data = Self::build_row_maps(&self.rows);

		let mut columns = Vec::new();

		for column_name in headers {
			let (field_type, values) = Self::build_source_column(
				&session,
				source,
				self.series_tag.as_ref(),
				&rows_data,
				column_name,
			)?;
			columns.push((column_name.text().to_string(), field_type, values));
		}

		typed_rows(columns)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::source_column")]
	fn build_source_column(
		session: &EvalContext<'_>,
		source: &ResolvedObject,
		series_tag: Option<&SumType>,
		rows_data: &[HashMap<String, &AliasExpression>],
		column_name: &Fragment,
	) -> Result<TypedColumn, ValueError> {
		let table_column = source.columns().iter().find(|col| col.name == column_name.text());
		let column_type = table_column.map_or(TypeSpec::bare(ValueType::Uint8), |tc| TypeSpec {
			value_type: tc.constraint.get_type(),
			optional: tc.constraint.is_optional(),
		});

		let mut column_data = Vec::with_capacity(rows_data.len());
		for row_data in rows_data {
			if let Some(alias_expr) = row_data.get(column_name.text()) {
				let mut eval_ctx = session.with_eval_empty();
				eval_ctx.target = table_column.map(|tc| {
					TargetColumn::of_column(Some(source.identifier().text().to_string()), tc)
				});

				if table_column.is_some() {
					column_data.push(evaluate_for_write(&alias_expr.expression, &eval_ctx)?);
				} else {
					let (_, value) = eval_constant(&alias_expr.expression, &eval_ctx)?;
					if matches!(value, Value::None { .. }) {
						column_data.push(value);
					} else {
						let sumtype = series_tag.expect(
							"the only inline column outside the schema is the series tag",
						);
						column_data.push(Value::Uint8(resolve_variant_tag(
							sumtype,
							&value,
							alias_expr.expression.full_fragment_owned(),
						)?));
					}
				}
			} else {
				column_data.push(Value::none());
			}
		}

		typed_column(Some(column_type), column_data, &|| column_name.clone(), |row, expected, found| {
			internal_error!(
				"inline column {} row {} is {}, but the column is {}",
				column_name.text(),
				row,
				found,
				expected
			)
		})
	}
}
