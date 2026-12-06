// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeSet, HashMap};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	error::diagnostic::query::column_not_found,
	expression::AliasExpression,
	interface::{catalog::sumtype::SumType, evaluate::TargetColumn, resolved::object::ResolvedObject},
	value::{
		batch::batch,
		column::{
			builder::ColumnBuilder,
			cast::cast_column_data,
			factory::{from_one, none, none_typed},
			headers::ColumnHeaders,
			view::group_by::common_key_type,
		},
	},
};
use reifydb_evaluate::expression::{context::EvalContext, eval::evaluate};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};
use tracing::instrument;

use crate::vm::{
	instruction::dml::series_insert::variant_tag::resolve_variant_tag,
	volcano::{
		inline::InlineDataNode,
		query::{QueryContext, eval_context_from_query},
	},
};

type EvaluatedColumnValues = (Vec<(Value, ValueType, Fragment)>, Option<ValueType>);

impl InlineDataNode {
	fn shared_integer_type(mut types: Vec<ValueType>) -> ValueType {
		let rank = |ty: &ValueType| match ty {
			ValueType::Int1 | ValueType::Uint1 => 0,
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
			[] => ValueType::Int1,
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

				let evaluated = evaluate(&eval_ctx, &alias_expr.expression)?;
				let evaluated = ColumnView::try_from(&evaluated)?;

				let evaluated_type = evaluated.get_type().inner_type().clone();
				let mut iter = evaluated.iter();
				if let Some(value) = iter.next() {
					if first_value_type.is_none() && !matches!(value, Value::None { .. }) {
						first_value_type = Some(evaluated_type.clone());
					}
					all_values.push((
						value,
						evaluated_type,
						alias_expr.expression.full_fragment_owned(),
					));
				} else {
					all_values.push((Value::none(), ValueType::Any, Fragment::none()));
				}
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
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let integers: Vec<ValueType> = all_values
			.iter()
			.filter(|(value, _, _)| !matches!(value, Value::None { .. }))
			.map(|(_, ty, _)| ty.clone())
			.collect();
		let wide_type = if !integers.is_empty() && integers.iter().all(|ty| ty.is_integer()) {
			Some(Self::shared_integer_type(integers))
		} else {
			first_value_type.map(|fvt| {
				let first = match fvt {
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
						_ if ty.is_integer() => wide,
						_ => Self::widen_numeric(wide, ty),
					})
			})
		};

		let column_data = if wide_type.is_none() {
			let none_type = all_values.iter().find_map(|(value, _, _)| match value {
				Value::None {
					inner,
				} if *inner != ValueType::Any => Some(inner.clone()),
				_ => None,
			});
			match none_type {
				Some(none_type) => none_typed(name, none_type, all_values.len()),
				None => none(name, all_values.len()),
			}
		} else {
			let wide = wide_type.clone().unwrap();
			let mut casts = Self::cast_value_groups(session, all_values, &wide, name)?;
			let mut data = ColumnBuilder::with_capacity(wide.clone(), 0);

			for (row, (value, value_type, _)) in all_values.iter().enumerate() {
				if matches!(value, Value::None { .. }) {
					data.push_none();
				} else if *value_type == wide {
					data.push_value(value.clone());
				} else if let Some(casted_value) = casts[row].take() {
					data.push_value(casted_value);
				} else {
					data.push_none();
				}
			}

			data.finish(name)
		};

		Ok(column_data)
	}

	fn cast_value_groups(
		session: &EvalContext<'_>,
		all_values: &[(Value, ValueType, Fragment)],
		wide: &ValueType,
		name: &str,
	) -> Result<Vec<Option<Value>>, ValueError> {
		let mut groups: Vec<(ValueType, Vec<usize>)> = Vec::new();
		let mut singles: Vec<usize> = Vec::new();
		for (row, (value, value_type, _)) in all_values.iter().enumerate() {
			if matches!(value, Value::None { .. }) || value_type == wide {
				continue;
			}
			if !Self::groups_by_type(value_type) {
				singles.push(row);
				continue;
			}
			match groups.iter_mut().find(|(ty, _)| ty == value_type) {
				Some((_, rows)) => rows.push(row),
				None => groups.push((value_type.clone(), vec![row])),
			}
		}

		let mut casts: Vec<Option<Value>> = vec![None; all_values.len()];
		let mut first_error: Option<(usize, ValueError)> = None;
		for (value_type, rows) in groups {
			let mut data = ColumnBuilder::with_capacity(value_type, rows.len());
			for &row in &rows {
				data.push_value(all_values[row].0.clone());
			}
			let data = data.finish(name);
			let eval_ctx = session.with_eval_empty();
			let fragment = all_values[rows[0]].2.clone();
			match cast_column_data(&eval_ctx, &ColumnView::try_from(&data)?, wide.clone(), fragment) {
				Ok(casted) => {
					let casted = ColumnView::try_from(&casted)?;
					for (index, &row) in rows.iter().enumerate() {
						casts[row] = Some(casted.get_value(index));
					}
				}
				Err(_) => Self::cast_each(
					session,
					all_values,
					&rows,
					wide,
					name,
					&mut casts,
					&mut first_error,
				)?,
			}
		}
		Self::cast_each(session, all_values, &singles, wide, name, &mut casts, &mut first_error)?;

		match first_error {
			Some((_, error)) => Err(error),
			None => Ok(casts),
		}
	}

	fn groups_by_type(value_type: &ValueType) -> bool {
		value_type.is_number()
			|| value_type.is_bool()
			|| value_type.is_utf8()
			|| value_type.is_blob()
			|| value_type.is_temporal()
			|| value_type.is_uuid()
			|| *value_type == ValueType::IdentityId
	}

	fn cast_each(
		session: &EvalContext<'_>,
		all_values: &[(Value, ValueType, Fragment)],
		rows: &[usize],
		wide: &ValueType,
		name: &str,
		casts: &mut [Option<Value>],
		first_error: &mut Option<(usize, ValueError)>,
	) -> Result<(), ValueError> {
		for &row in rows {
			if first_error.as_ref().is_some_and(|(failed, _)| *failed < row) {
				break;
			}
			let (value, _, fragment) = &all_values[row];
			let temp_data = from_one(name, value.clone());
			let eval_ctx = session.with_eval_empty();
			match cast_column_data(
				&eval_ctx,
				&ColumnView::try_from(&temp_data)?,
				wide.clone(),
				fragment.clone(),
			) {
				Ok(casted) => casts[row] = ColumnView::try_from(&casted)?.iter().next(),
				Err(error) => {
					*first_error = Some((row, error));
					break;
				}
			}
		}
		Ok(())
	}

	pub(crate) fn next_infer_namespace(&mut self, ctx: &QueryContext) -> Result<Option<RecordBatch>, ValueError> {
		let all_columns = Self::collect_column_names(&self.rows);
		let rows_data = Self::build_row_maps(&self.rows);

		let session = eval_context_from_query(ctx);

		let mut columns = Vec::new();

		for column_name in all_columns {
			let (all_values, first_value_type) =
				Self::eval_column_values(&session, &rows_data, &column_name)?;

			columns.push(Self::materialize_inferred_column(
				&session,
				&all_values,
				first_value_type,
				&column_name,
			)?);
		}

		let columns = batch(columns)?;
		self.headers = Some(ColumnHeaders::from_batch(&columns));

		Ok(Some(columns))
	}

	pub(crate) fn next_with_source(&mut self, ctx: &QueryContext) -> Result<Option<RecordBatch>, ValueError> {
		let source = ctx.source.as_ref().unwrap();
		let headers = self.headers.as_ref().unwrap();
		let session = eval_context_from_query(ctx);

		if let Some(unknown) = self
			.rows
			.iter()
			.flatten()
			.find(|alias| !headers.columns.iter().any(|c| c.text() == alias.alias.0.text()))
		{
			return_error!(column_not_found(unknown.fragment.clone()));
		}

		let rows_data = Self::build_row_maps(&self.rows);

		let mut columns = Vec::new();

		for column_name in &headers.columns {
			columns.push(Self::build_source_column(
				&session,
				source,
				self.series_tag.as_ref(),
				&rows_data,
				column_name,
			)?);
		}

		let columns = batch(columns)?;

		Ok(Some(columns))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::source_column")]
	fn build_source_column(
		session: &EvalContext<'_>,
		source: &ResolvedObject,
		series_tag: Option<&SumType>,
		rows_data: &[HashMap<String, &AliasExpression>],
		column_name: &Fragment,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let table_column = source.columns().iter().find(|col| col.name == column_name.text());

		let mut column_data = if let Some(tc) = table_column {
			ColumnBuilder::with_capacity(tc.constraint.get_type(), rows_data.len())
		} else {
			ColumnBuilder::with_capacity(ValueType::Uint1, 0)
		};

		for row_data in rows_data {
			if let Some(alias_expr) = row_data.get(column_name.text()) {
				let mut eval_ctx = session.with_eval_empty();
				eval_ctx.target = table_column.map(|tc| {
					TargetColumn::of_column(Some(source.identifier().text().to_string()), tc)
				});

				let evaluated = evaluate(&eval_ctx, &alias_expr.expression)?;
				let evaluated = ColumnView::try_from(&evaluated)?;

				let eval_len = evaluated.len();
				if table_column.is_some() {
					if eval_len == 1 {
						column_data.extend(&evaluated)?;
					} else if eval_len == 0 {
						column_data.push_value(Value::none());
					} else {
						let first_value = evaluated.iter().next().unwrap_or(Value::none());
						column_data.push_value(first_value);
					}
				} else {
					let value = if eval_len > 0 {
						evaluated.iter().next().unwrap_or(Value::none())
					} else {
						Value::none()
					};
					if matches!(value, Value::None { .. }) {
						column_data.push_none();
					} else {
						let sumtype = series_tag.expect(
							"the only inline column outside the schema is the series tag",
						);
						column_data.push_value(Value::Uint1(resolve_variant_tag(
							sumtype,
							&value,
							alias_expr.expression.full_fragment_owned(),
						)?));
					}
				}
			} else {
				column_data.push_value(Value::none());
			}
		}

		Ok(column_data.finish(column_name.text()))
	}
}
