// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, iter::once, mem};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, names::NameLookup},
	shape::RowFamily,
	view::{Row, RowSlot},
};
use reifydb_model::{
	interface::{
		catalog::{
			column::{Column, columns_layout, source_layout, source_system_columns},
			dictionary::Dictionary,
			flow::OperatorId,
			series::Series,
			sumtype::SumType,
		},
		change::{Change, Diff, Diffs},
	},
	internal_error,
	partition::layout::DecodeIds,
	value::rows::resolved_values,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_rql_expression::{
	AliasExpression, Expression,
	identifier::ColumnIdentifier,
	reference::{ColumnExpression, IdentExpression},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::Constraint,
		dictionary::{DictionaryEntryId, DictionaryId},
		sumtype::SumTypeId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, scalar::ScalarType},
	},
};
use smallvec::SmallVec;

use crate::{error::FlowSinkError, operator::source::align::Aligner, txn::Resolve};

mod align;

pub struct SourceOperator {
	operator: OperatorId,
	layout: RowLayout,
	columns: Vec<Column>,
}

impl SourceOperator {
	pub fn from_columns(operator: OperatorId, columns: &[Column], family: RowFamily) -> Result<Self, ValueError> {
		Ok(Self {
			operator,
			layout: columns_layout(columns, family)?,
			columns: columns.to_vec(),
		})
	}

	pub fn from_series(operator: OperatorId, series: &Series) -> Result<Self, ValueError> {
		Ok(Self {
			operator,
			layout: series_layout(series)?,
			columns: Vec::new(),
		})
	}

	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(self.layout.clone()))
	}

	pub fn apply(&self, change: Change) -> Result<Change, ValueError> {
		let commit = Value::Uint64(change.version.commit.0);
		let mut aligner = Aligner::new(&self.columns);
		let diffs = change
			.diffs
			.into_iter()
			.map(|diff| aligner.align(diff))
			.filter_map(Result::transpose)
			.map(|diff| map_sides(diff?, |rows| stamp_commit_version(&self.layout, rows, &commit)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Change::from_flow(self.operator, change.version, diffs, change.changed_at))
	}
}

pub fn series_layout(series: &Series) -> Result<RowLayout, ValueError> {
	let data: Vec<Column> = series.data_columns().cloned().collect();
	source_layout(Some(series.key_field()), &data, &source_system_columns(RowFamily::Series))
}

fn stamp_commit_version(layout: &RowLayout, rows: &[Row], commit: &Value) -> Result<Vec<Row>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(RowSlot::Overlay(index)) = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::CommitVersion.name())
		.map(|column| column.slot)
	else {
		return Err(internal_error!("the source layout has no overlay commit version"));
	};
	let index = usize::from(index);
	rows.iter()
		.map(|row| {
			let (bases, mut overlay) = row.clone().into_parts();
			let Some(stamp) = overlay.get_mut(index) else {
				return Err(internal_error!("a source row has no commit version slot {}", index));
			};
			*stamp = commit.clone();
			Ok(Row::new(bases, overlay))
		})
		.collect()
}

pub fn map_sides(diff: Diff, mut side: impl FnMut(&[Row]) -> Result<Vec<Row>, ValueError>) -> Result<Diff, ValueError> {
	Ok(match diff {
		Diff::Insert {
			post,
			origin,
		} => Diff::Insert {
			post: side(&post)?.into(),
			origin,
		},
		Diff::Update {
			pre,
			post,
			origin,
		} => Diff::update_with_origin(side(&pre)?, side(&post)?, origin),
		Diff::Remove {
			pre,
			origin,
		} => Diff::Remove {
			pre: side(&pre)?.into(),
			origin,
		},
	})
}

pub fn decode_change<T: Resolve + ?Sized>(
	txn: &mut T,
	layout: &RowLayout,
	change: Change,
) -> Result<(RowLayout, Change), ValueError> {
	decode_change_where(txn, layout, change, |_, _| true)
}

pub fn decode_change_keeping<T: Resolve + ?Sized>(
	txn: &mut T,
	layout: &RowLayout,
	change: Change,
	kept: &[Column],
) -> Result<(RowLayout, Change), ValueError> {
	let names = NameLookup::new(kept.iter().map(|column| column.name.as_str()));
	decode_change_where(txn, layout, change, |name, id| {
		names.first(name).is_some_and(|index| kept[index].dictionary_id != Some(id))
	})
}

fn decode_change_where<T: Resolve + ?Sized>(
	txn: &mut T,
	layout: &RowLayout,
	mut change: Change,
	decode: impl Fn(&str, DictionaryId) -> bool,
) -> Result<(RowLayout, Change), ValueError> {
	let mut decoded: Vec<(usize, Dictionary)> = Vec::new();
	for (index, column) in layout.columns().iter().enumerate() {
		let Some(id) = dictionary_column(&column.field_type) else {
			continue;
		};
		if !decode(&column.name, id) {
			continue;
		}
		let dictionary = txn.dictionary(id)?.ok_or_else(|| {
			ValueError::from(FlowSinkError::DictionaryNotFound {
				dictionary_id: format!("{:?}", id),
				column: column.name.clone(),
			})
		})?;
		decoded.push((index, dictionary));
	}
	if decoded.is_empty() {
		return Ok((layout.clone(), change));
	}
	let decoded_columns = layout
		.columns()
		.iter()
		.enumerate()
		.map(|(index, column)| {
			let field_type = match decoded.binary_search_by_key(&index, |(at, _)| *at).is_ok() {
				true => FieldType {
					value_type: decoded_type(column)?.value_type(),
					optional: column.field_type.optional,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
					none_only: false,
				},
				false => column.field_type.clone(),
			};
			Ok((column.name.clone(), field_type))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let decoded_layout = RowLayout::overlay(decoded_columns)?;
	let diffs = mem::take(&mut change.diffs);
	change.diffs = diffs
		.into_iter()
		.map(|diff| map_sides(diff, |rows| decode_rows(txn, layout, rows, &decoded)))
		.collect::<Result<Diffs, ValueError>>()?;
	Ok((decoded_layout, change))
}

fn decode_rows<T: Resolve + ?Sized>(
	txn: &mut T,
	layout: &RowLayout,
	rows: &[Row],
	decoded: &[(usize, Dictionary)],
) -> Result<Vec<Row>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let mut values: Vec<Vec<Value>> = rows.iter().map(|row| layout.values(row).into_vec()).collect();
	for (index, dictionary) in decoded {
		let ids: Vec<Value> = values.iter().map(|row| row[*index].clone()).collect();
		for (row, value) in values.iter_mut().zip(decode_ids(txn, dictionary, &ids)?) {
			row[*index] = value;
		}
	}
	Ok(values.into_iter().map(|values| Row::new(SmallVec::new(), values.into())).collect())
}

pub fn decode_ids<T: Resolve + ?Sized>(
	txn: &mut T,
	dictionary: &Dictionary,
	ids: &[Value],
) -> Result<Vec<Value>, ValueError> {
	let mut distinct: Vec<DictionaryEntryId> = Vec::new();
	let mut indexes: HashMap<u128, usize> = HashMap::new();
	let picks: Vec<Option<usize>> = ids
		.iter()
		.map(|value| match value {
			Value::DictionaryId(id, _) => Ok(Some(*indexes.entry(id.to_u128()).or_insert_with(|| {
				distinct.push(*id);
				distinct.len() - 1
			}))),
			Value::None {
				..
			} => Ok(None),
			other => Err(internal_error!("dictionary column holds {} instead of an id", other.get_type())),
		})
		.collect::<Result<_, ValueError>>()?;
	let found = match distinct.is_empty() {
		true => Vec::new(),
		false => txn.resolve(dictionary, &distinct)?,
	};
	resolved_values(dictionary, &distinct, picks, found)
}

pub struct ResolvedIds<'a, T: Resolve + ?Sized>(pub &'a mut T);

impl<T: Resolve + ?Sized> DecodeIds for ResolvedIds<'_, T> {
	fn decode_ids(&mut self, dictionary: DictionaryId, ids: &[Value]) -> Result<Vec<Value>, ValueError> {
		let found = self.0.dictionary(dictionary)?.ok_or_else(|| {
			internal_error!("dictionary {:?} of a partition column is not in the catalog", dictionary)
		})?;
		decode_ids(self.0, &found, ids)
	}
}

pub fn dictionary_column(field_type: &FieldType) -> Option<DictionaryId> {
	match field_type.value_type {
		ValueType::DictionaryId(_) => field_type.dictionary_id,
		_ => None,
	}
}

pub fn decoded_type(column: &LayoutColumn) -> Result<ScalarType, ValueError> {
	match column.field_type.value_type.clone() {
		ValueType::DictionaryId(decoded) => Ok(decoded),
		other => Err(internal_error!(
			"dictionary column {} holds {} instead of a dictionary id",
			column.name,
			other
		)),
	}
}

pub fn decoded_layout(
	layout: &RowLayout,
	mut dictionary: impl FnMut(DictionaryId) -> Result<Option<Dictionary>, ValueError>,
) -> Result<RowLayout, ValueError> {
	for column in layout.columns() {
		let Some(id) = dictionary_column(&column.field_type) else {
			continue;
		};
		dictionary(id)?.ok_or_else(|| {
			ValueError::from(FlowSinkError::DictionaryNotFound {
				dictionary_id: format!("{:?}", id),
				column: column.name.clone(),
			})
		})?;
	}
	decoded_types(layout)
}

pub fn decoded_types(layout: &RowLayout) -> Result<RowLayout, ValueError> {
	let mut columns = Vec::with_capacity(layout.columns().len());
	for column in layout.columns() {
		let field_type = &column.field_type;
		let (ValueType::DictionaryId(decoded), Some(_)) =
			(field_type.value_type.clone(), field_type.dictionary_id)
		else {
			columns.push((column.name.clone(), field_type.clone()));
			continue;
		};
		columns.push((
			column.name.clone(),
			FieldType {
				value_type: decoded.value_type(),
				optional: field_type.optional,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		));
	}
	RowLayout::overlay(columns)
}

pub fn sumtype_tags(columns: &[Column]) -> HashMap<String, SumTypeId> {
	columns.iter()
		.filter_map(|column| match column.constraint.constraint() {
			Some(Constraint::SumType(id)) => Some((column.name.clone(), *id)),
			_ => None,
		})
		.collect()
}

pub fn expand_enum_groups(
	parent: Option<&RowLayout>,
	expressions: Vec<Expression>,
	mut sumtype: impl FnMut(SumTypeId) -> Result<SumType, ValueError>,
) -> Result<Vec<Expression>, ValueError> {
	let Some(parent) = parent else {
		return Ok(expressions);
	};
	let mut expanded = Vec::with_capacity(expressions.len());
	for expression in expressions {
		let (label, column) = match &expression {
			Expression::Column(column) => (column.0.name.text().to_string(), column.clone()),
			Expression::Alias(alias) => match alias.expression.as_ref() {
				Expression::Column(column) => (alias.alias.0.text().to_string(), column.clone()),
				_ => {
					expanded.push(expression);
					continue;
				}
			},
			_ => {
				expanded.push(expression);
				continue;
			}
		};
		let name = column.0.name.text().to_string();
		let Some(id) = parent.enum_column(&name).and_then(|column| column.field_type.sumtype) else {
			expanded.push(expression);
			continue;
		};
		let sumtype = sumtype(id)?;
		if sumtype.variants.iter().all(|variant| variant.fields.is_empty()) {
			expanded.push(expression);
			continue;
		}
		let suffixes = once("tag".to_string()).chain(sumtype.variants.iter().flat_map(|variant| {
			variant.fields.iter().map(move |field| format!("{}_{}", variant.name, field.name))
		}));
		for suffix in suffixes {
			let source = format!("{name}_{suffix}");
			let target = format!("{label}_{suffix}");
			let reference = Expression::Column(ColumnExpression(ColumnIdentifier {
				object: column.0.object.clone(),
				name: Fragment::internal(&source),
			}));
			expanded.push(match source == target {
				true => reference,
				false => Expression::Alias(AliasExpression {
					alias: IdentExpression(Fragment::internal(&target)),
					expression: Box::new(reference),
					fragment: Fragment::internal(&target),
				}),
			});
		}
	}
	Ok(expanded)
}

pub fn mark_layout(layout: &RowLayout, sumtypes: &HashMap<String, SumTypeId>) -> Result<RowLayout, ValueError> {
	let columns = layout
		.columns()
		.iter()
		.map(|column| {
			let mut field_type = column.field_type.clone();
			if let Some(id) = sumtypes.get(&column.name) {
				if field_type.value_type != ValueType::Uint8 {
					return Err(internal_error!("sumtype tag column {} is not uint8", column.name));
				}
				field_type.sumtype = Some(*id);
			}
			Ok((column.name.clone(), field_type))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	RowLayout::overlay(columns)
}

pub fn catalog_layout(columns: &[Column]) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(columns.iter().map(|column| (column.name.clone(), column_field_type(column))))
}

fn column_field_type(column: &Column) -> FieldType {
	let Some(id) = column.dictionary_id else {
		return FieldType {
			value_type: column.constraint.get_type(),
			optional: column.constraint.is_optional(),
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		};
	};
	FieldType {
		value_type: ValueType::DictionaryId(
			column.decoded_type().unwrap_or_else(|error| {
				panic!("dictionary column {} cannot be read: {error}", column.name)
			}),
		),
		optional: column.constraint.is_optional(),
		bytes_max: None,
		dictionary_id: Some(id),
		sumtype: None,
		none_only: false,
	}
}
