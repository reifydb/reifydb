// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	mem,
};

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::Row,
};
use reifydb_model::{
	error::diagnostic::query::{column_not_found, memory_limit_exceeded},
	interface::{
		catalog::sumtype::SumType,
		evaluate::TargetColumn,
		resolved::object::{ObjectColumns, ResolvedObject},
	},
	internal_error,
	value::{
		cast::cast_scalar,
		group::common_key_type,
		rows::{typed_column, typed_rows},
	},
};
use reifydb_rql_evaluate::{expression::context::EvalContext, memory::GrowingRow, tree::row::eval_constant};
use reifydb_rql_expression::AliasExpression;
use reifydb_value::{
	byte_size::ByteSize,
	error::{ValueError, diagnostic::query::too_many_columns},
	fragment::Fragment,
	return_error,
	value::{
		Value,
		column_count::ColumnCount,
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
type NamedColumn = (String, FieldType, Vec<Value>);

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

struct Widening {
	wide: ValueType,
	has_decimal: bool,
}

impl Widening {
	fn start(first: ValueType, types: &[ValueType]) -> Self {
		let has_decimal = types.iter().any(|ty| matches!(ty, ValueType::Decimal { .. }));
		let wide = match first {
			_ if first.is_integer() && has_decimal => first,
			_ if first.is_integer() => ValueType::Int128,
			_ if first.is_floating_point() => ValueType::Float64,
			_ => first,
		};
		Self {
			wide,
			has_decimal,
		}
	}

	fn add(&mut self, ty: ValueType) {
		let wide = mem::replace(&mut self.wide, ValueType::Any);
		let widened = self.widen(wide, ty);
		self.wide = widened;
	}

	fn widen(&self, wide: ValueType, ty: ValueType) -> ValueType {
		match wide {
			ValueType::Decimal {
				..
			} => widen_numeric(wide, ty),
			_ if ty.is_integer() && wide.is_integer() && self.has_decimal => wider_integer(wide, ty),
			_ if ty.is_integer() => wide,
			_ => widen_numeric(wide, ty),
		}
	}
}

struct SourceColumns<'a> {
	session: EvalContext<'a>,
	source: ObjectColumns<'a>,
	series_tag: Option<&'a SumType>,
	rows: Vec<HashMap<String, &'a AliasExpression>>,
	columns: Vec<NamedColumn>,
	growing: GrowingRow<'a>,
}

impl SourceColumns<'_> {
	fn push(&mut self, column_name: &Fragment) -> Result<(), ValueError> {
		let (field_type, values) = InlineRows::build_source_column(
			&self.session,
			&self.source,
			self.series_tag,
			&self.rows,
			column_name,
			&mut self.growing,
		)?;
		self.columns.push((column_name.text().to_string(), field_type, values));
		Ok(())
	}
}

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
		growing: &mut GrowingRow<'_>,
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
				growing.add(&value)?;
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
		let Some(wide) = Self::find_widest_type(all_values, first_value_type) else {
			return Self::type_none_column(all_values);
		};
		let casts = Self::cast_values(session, all_values, &wide)?;
		let values = Self::merge_casts(all_values, casts, &wide);
		Self::type_wide_column(name, wide, values)
	}

	fn find_widest_type(
		all_values: &[(Value, ValueType, Fragment)],
		first_value_type: Option<ValueType>,
	) -> Option<ValueType> {
		let types = Self::collect_known_types(all_values);
		if !types.is_empty() && types.iter().all(|ty| ty.is_integer()) {
			return Self::share_integers(types);
		}
		let first = first_value_type?;
		Self::widen_first(first, types)
	}

	fn collect_known_types(all_values: &[(Value, ValueType, Fragment)]) -> Vec<ValueType> {
		all_values
			.iter()
			.filter(|(value, _, _)| !matches!(value, Value::None { .. }))
			.map(|(_, ty, _)| ty.clone())
			.collect()
	}

	fn share_integers(types: Vec<ValueType>) -> Option<ValueType> {
		let shared = Self::shared_integer_type(types);
		Some(shared)
	}

	fn widen_first(first: ValueType, types: Vec<ValueType>) -> Option<ValueType> {
		let types = Self::keep_numbers(types);
		let mut widening = Widening::start(first, &types);
		for ty in types {
			widening.add(ty);
		}
		Some(widening.wide)
	}

	fn keep_numbers(mut types: Vec<ValueType>) -> Vec<ValueType> {
		types.retain(|ty| ty.is_floating_point() || ty.is_integer() || matches!(ty, ValueType::Decimal { .. }));
		types
	}

	fn type_none_column(all_values: &[(Value, ValueType, Fragment)]) -> Result<TypedColumn, ValueError> {
		let none_type = all_values.iter().find_map(|(value, _, _)| match value {
			Value::None {
				inner,
			} if *inner != ValueType::Any => Some(inner.clone()),
			_ => None,
		});
		let Some(base) = none_type else {
			return Ok((FieldType::none_only(), all_values.iter().map(|_| Value::none()).collect()));
		};
		Ok((
			FieldType {
				optional: true,
				..FieldType::from(base.clone())
			},
			all_values.iter().map(|_| Value::none_of(base.clone())).collect(),
		))
	}

	fn merge_casts(
		all_values: &[(Value, ValueType, Fragment)],
		mut casts: Vec<Option<Value>>,
		wide: &ValueType,
	) -> Vec<Value> {
		all_values
			.iter()
			.enumerate()
			.map(|(row, (value, value_type, _))| match value {
				Value::None {
					..
				} => value.clone(),
				_ if value_type == wide => value.clone(),
				_ => casts[row].take().unwrap_or_else(Value::none),
			})
			.collect()
	}

	fn type_wide_column(name: &str, wide: ValueType, values: Vec<Value>) -> Result<TypedColumn, ValueError> {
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
		if all_columns.len() > ColumnCount::MAX.columns() {
			return_error!(too_many_columns(Fragment::None));
		}
		let cells = ByteSize::from_bytes((all_columns.len() * self.rows.len() * size_of::<Value>()) as u64);
		if cells > ctx.memory.limit() {
			return_error!(memory_limit_exceeded(cells, ctx.memory.limit()));
		}
		let rows_data = Self::build_row_maps(&self.rows);

		let session = eval_context_from_query(ctx);

		let mut columns = Vec::new();
		let mut growing = ctx.symbols.memory().growing();

		for column_name in all_columns {
			Self::infer_column(&session, &rows_data, column_name, &mut columns, &mut growing)?;
		}

		typed_rows(columns)
	}

	fn infer_column(
		session: &EvalContext<'_>,
		rows_data: &[HashMap<String, &AliasExpression>],
		column_name: String,
		columns: &mut Vec<NamedColumn>,
		growing: &mut GrowingRow<'_>,
	) -> Result<(), ValueError> {
		let (all_values, first_value_type) =
			Self::eval_column_values(session, rows_data, &column_name, growing)?;

		let (field_type, values) =
			Self::materialize_inferred_column(session, &all_values, first_value_type, &column_name)?;
		let column = (column_name, field_type, values);
		columns.push(column);
		Ok(())
	}

	pub(crate) fn source_rows(&self, ctx: &QueryContext) -> Result<(RowLayout, Vec<Row>), ValueError> {
		let (source, headers) = self.source_headers(ctx);
		let session = eval_context_from_query(ctx);
		self.refuse_unknown_columns(headers)?;

		let rows = Self::build_row_maps(&self.rows);
		let series_tag = self.series_tag.as_ref();
		let columns = Vec::new();
		let mut source_columns = SourceColumns {
			session,
			source: source.lookup(),
			series_tag,
			rows,
			columns,
			growing: ctx.symbols.memory().growing(),
		};

		for column_name in headers {
			source_columns.push(column_name)?;
		}

		typed_rows(source_columns.columns)
	}

	fn source_headers<'a>(&'a self, context: &'a QueryContext) -> (&'a ResolvedObject, &'a [Fragment]) {
		(context.source.as_ref().unwrap(), self.headers.as_ref().unwrap())
	}

	fn refuse_unknown_columns(&self, headers: &[Fragment]) -> Result<(), ValueError> {
		let known = NameLookup::new(headers.iter().map(Fragment::text));
		if let Some(unknown) = self.rows.iter().flatten().find(|alias| !known.contains(alias.alias.0.text())) {
			return_error!(column_not_found(unknown.fragment.clone()));
		}
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::source_column")]
	fn build_source_column(
		session: &EvalContext<'_>,
		source: &ObjectColumns<'_>,
		series_tag: Option<&SumType>,
		rows_data: &[HashMap<String, &AliasExpression>],
		column_name: &Fragment,
		growing: &mut GrowingRow<'_>,
	) -> Result<TypedColumn, ValueError> {
		let table_column = source.find(column_name.text());
		let column_type = table_column.map_or(TypeSpec::bare(ValueType::Uint8), |tc| TypeSpec {
			value_type: tc.constraint.get_type(),
			optional: tc.constraint.is_optional(),
		});

		let mut column_data = Vec::with_capacity(rows_data.len());
		for row_data in rows_data {
			if let Some(alias_expr) = row_data.get(column_name.text()) {
				let mut eval_ctx = session.with_eval_empty();
				eval_ctx.target = table_column.map(|tc| {
					TargetColumn::of_column(
						Some(source.object().identifier().text().to_string()),
						tc,
					)
				});

				if table_column.is_some() {
					let value = evaluate_for_write(&alias_expr.expression, &eval_ctx)?;
					growing.add(&value)?;
					column_data.push(value);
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
