// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer},
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{OVERLAY_INLINE_CAP, Row, RowBase, RowOverlayIndex, RowSlot},
	},
};
use reifydb_core::{
	error::diagnostic::operation,
	internal_error,
	value::column::{key::extend_key, view::group_by::common_key_type},
};
use reifydb_evaluate::tree::row::RowExpr;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::SmallVec;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode, charge_query_memory_bytes},
	sort::column_type,
};

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum JoinMode {
	Inner,
	Left,
}

pub(crate) fn load_all<'a>(
	node: &mut Box<dyn QueryNode>,
	rx: &mut Transaction<'a>,
	ctx: &mut QueryContext,
) -> Result<Vec<Row>, ValueError> {
	let mut rows = Vec::new();
	let mut charged = 0usize;
	let mut total = 0usize;
	while let Some(row) = node.next(rx, ctx)? {
		total += row.charge_size();
		charge_query_memory_bytes(&ctx.memory, &mut charged, total)?;
		rows.push(row);
	}
	Ok(rows)
}

pub(crate) fn user_columns(layout: &RowLayout) -> Vec<&LayoutColumn> {
	layout.columns().iter().filter(|column| !column.name.starts_with('#')).collect()
}

pub(crate) fn qualified_names(
	left: &RowLayout,
	right: &RowLayout,
	alias: &Option<Fragment>,
	excluded_right: &[usize],
) -> Vec<String> {
	let mut names: Vec<String> = user_columns(left).iter().map(|column| column.name.clone()).collect();
	let alias_text = alias.as_ref().map(|alias| alias.text()).unwrap_or("other");
	for (index, column) in user_columns(right).iter().enumerate() {
		if excluded_right.contains(&index) {
			continue;
		}
		let prefixed = format!("{}_{}", alias_text, column.name);
		let mut name = prefixed.clone();
		let mut counter = 2;
		while names.contains(&name) {
			name = format!("{}_{}", prefixed, counter);
			counter += 1;
		}
		names.push(name);
	}
	names
}

fn extent(layout: &RowLayout) -> (usize, usize) {
	layout.columns().iter().fold((0, 0), |(bases, overlay), column| match column.slot {
		RowSlot::Base {
			base,
			..
		}
		| RowSlot::Header {
			base,
			..
		} => (bases.max(usize::from(base) + 1), overlay),
		RowSlot::Overlay(index) => (bases, overlay.max(usize::from(index) + 1)),
	})
}

fn optional(field_type: &FieldType) -> FieldType {
	let value_type = match &field_type.value_type {
		Some(ValueType::Option(inner)) => Some(ValueType::Option(inner.clone())),
		Some(value_type) => Some(ValueType::Option(Box::new(value_type.clone()))),
		None => None,
	};
	FieldType {
		value_type,
		..field_type.clone()
	}
}

fn base_index(index: usize) -> Result<u8, ValueError> {
	u8::try_from(index).map_err(|_| internal_error!("base {} is past what a row slot can name", index))
}

pub(crate) struct JoinShape {
	layout: RowLayout,
	condition: RowLayout,
	mode: JoinMode,
	left_bases: usize,
	left_overlay: usize,
	right_bases: usize,
	right_overlay: usize,
	right_values: Vec<(RowSlot, ValueType)>,
	row_numbers: bool,
	times: Option<(RowSlot, RowSlot)>,
}

impl JoinShape {
	pub(crate) fn new(
		left: &RowLayout,
		right: &RowLayout,
		alias: &Option<Fragment>,
		excluded_right: &[usize],
		mode: JoinMode,
	) -> Result<Self, ValueError> {
		let (left_bases, left_overlay) = extent(left);
		let (right_bases, right_overlay) = extent(right);
		let right_user = user_columns(right);
		let shift = |slot: RowSlot, position: usize| -> Result<RowSlot, ValueError> {
			Ok(match (mode, slot) {
				(JoinMode::Left, _) => {
					RowSlot::Overlay(RowOverlayIndex::try_from(left_overlay + position)?)
				}
				(
					JoinMode::Inner,
					RowSlot::Base {
						base,
						index,
					},
				) => RowSlot::Base {
					base: base_index(left_bases + usize::from(base))?,
					index,
				},
				(
					JoinMode::Inner,
					RowSlot::Header {
						base,
						value,
					},
				) => RowSlot::Header {
					base: base_index(left_bases + usize::from(base))?,
					value,
				},
				(JoinMode::Inner, RowSlot::Overlay(index)) => {
					RowSlot::Overlay(RowOverlayIndex::try_from(left_overlay + usize::from(index))?)
				}
			})
		};

		let names = qualified_names(left, right, alias, excluded_right);
		let mut columns = Vec::with_capacity(names.len() + 2);
		let mut condition = Vec::new();
		for column in user_columns(left) {
			columns.push(LayoutColumn {
				name: names[columns.len()].clone(),
				field_type: column.field_type.clone(),
				slot: column.slot,
			});
			condition.push(column.clone());
		}
		for (position, column) in right_user.iter().enumerate() {
			let slot = shift(column.slot, position)?;
			condition.push(LayoutColumn {
				name: match alias {
					Some(alias) => format!("{}.{}", alias.text(), column.name),
					None => column.name.clone(),
				},
				field_type: column.field_type.clone(),
				slot,
			});
			if excluded_right.contains(&position) {
				continue;
			}
			columns.push(LayoutColumn {
				name: names[columns.len()].clone(),
				field_type: match mode {
					JoinMode::Inner => column.field_type.clone(),
					JoinMode::Left => optional(&column.field_type),
				},
				slot,
			});
		}

		let right_values = match mode {
			JoinMode::Inner => Vec::new(),
			JoinMode::Left => right_user
				.iter()
				.map(|column| (column.slot, column_type(&column.field_type).inner_type().clone()))
				.collect(),
		};
		let mut next_overlay = left_overlay
			+ match mode {
				JoinMode::Inner => right_overlay,
				JoinMode::Left => right_values.len(),
			};

		let left_time = left.position(SystemColumn::Time.name()).map(|index| &left.columns()[index]);
		let right_time = right.position(SystemColumn::Time.name()).map(|index| right.columns()[index].slot);
		let times = match (left_time, right_time) {
			(Some(left_time), Some(right_time)) => Some((left_time.slot, right_time)),
			_ => None,
		};
		let row_numbers = left.position(SystemColumn::RowNumbers.name()).is_some();
		for column in left.columns().iter().filter(|column| column.name.starts_with('#')) {
			let is_row_number = column.name == SystemColumn::RowNumbers.name();
			let is_merged_time = times.is_some() && column.name == SystemColumn::Time.name();
			if !is_row_number && !is_merged_time {
				columns.push(column.clone());
				continue;
			}
			columns.push(LayoutColumn {
				name: column.name.clone(),
				field_type: column.field_type.clone(),
				slot: RowSlot::Overlay(RowOverlayIndex::try_from(next_overlay)?),
			});
			next_overlay += 1;
		}

		Ok(Self {
			layout: RowLayout::new(columns),
			condition: RowLayout::new(condition),
			mode,
			left_bases,
			left_overlay,
			right_bases: match mode {
				JoinMode::Inner => right_bases,
				JoinMode::Left => 0,
			},
			right_overlay,
			right_values,
			row_numbers,
			times,
		})
	}

	pub(crate) fn layout(&self) -> &RowLayout {
		&self.layout
	}

	pub(crate) fn condition(&self) -> &RowLayout {
		&self.condition
	}

	pub(crate) fn join(&self, left: &Row, right: Option<&Row>, row_number: u64) -> Result<Row, ValueError> {
		let left_bases = left.bases().get(..self.left_bases).ok_or_else(|| {
			internal_error!(
				"a left row holds {} bases, its layout names {}",
				left.bases().len(),
				self.left_bases
			)
		})?;
		let left_overlay = left.overlay().get(..self.left_overlay).ok_or_else(|| {
			internal_error!(
				"a left row holds {} overlay values, its layout names {}",
				left.overlay().len(),
				self.left_overlay
			)
		})?;
		let mut bases: SmallVec<[RowBase; 2]> = left_bases.iter().cloned().collect();
		let mut overlay: SmallVec<[Value; OVERLAY_INLINE_CAP]> = left_overlay.iter().cloned().collect();
		match (self.mode, right) {
			(JoinMode::Inner, Some(right)) => {
				let right_bases = right.bases().get(..self.right_bases).ok_or_else(|| {
					internal_error!(
						"a right row holds {} bases, its layout names {}",
						right.bases().len(),
						self.right_bases
					)
				})?;
				let right_overlay = right.overlay().get(..self.right_overlay).ok_or_else(|| {
					internal_error!(
						"a right row holds {} overlay values, its layout names {}",
						right.overlay().len(),
						self.right_overlay
					)
				})?;
				bases.extend(right_bases.iter().cloned());
				overlay.extend(right_overlay.iter().cloned());
			}
			(JoinMode::Inner, None) => return Err(internal_error!("an inner join row has no right side")),
			(JoinMode::Left, Some(right)) => {
				overlay.extend(self.right_values.iter().map(|(slot, _)| right.value(*slot)));
			}
			(JoinMode::Left, None) => {
				overlay.extend(self.right_values.iter().map(|(_, ty)| Value::none_of(ty.clone())));
			}
		}
		if self.row_numbers {
			overlay.push(Value::Uint64(row_number));
		}
		if let Some((left_time, right_time)) = self.times {
			let merged =
				match (left.datetime(left_time), right.and_then(|right| right.datetime(right_time))) {
					(Some(left), Some(right)) => Value::DateTime(left.max(right)),
					(Some(left), None) => Value::DateTime(left),
					(None, _) => Value::none_of(ValueType::DateTime),
				};
			overlay.push(merged);
		}
		Ok(Row::new(bases, overlay))
	}
}

pub(crate) struct JoinCondition {
	expressions: Vec<RowExpr>,
	unbound: Option<ValueError>,
}

impl JoinCondition {
	pub(crate) fn new(bound: Result<Vec<RowExpr>, ValueError>) -> Self {
		match bound {
			Ok(expressions) => Self {
				expressions,
				unbound: None,
			},
			Err(error) => Self {
				expressions: Vec::new(),
				unbound: Some(error),
			},
		}
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.expressions.is_empty() && self.unbound.is_none()
	}

	pub(crate) fn holds(&mut self, row: &Row, statement: &StatementContext) -> Result<bool, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		for expression in &self.expressions {
			if !matches!(expression.eval(row, statement)?, Value::Bool(true)) {
				return Ok(false);
			}
		}
		Ok(true)
	}

	pub(crate) fn holds_evaluating_all(
		&mut self,
		row: &Row,
		statement: &StatementContext,
	) -> Result<bool, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let mut all_true = true;
		for expression in &self.expressions {
			all_true &= matches!(expression.eval(row, statement)?, Value::Bool(true));
		}
		Ok(all_true)
	}
}

pub(crate) struct JoinKey {
	slots: Vec<(RowSlot, ValueType)>,
}

impl JoinKey {
	pub(crate) fn new(layout: &RowLayout, indices: &[usize]) -> Self {
		let user = user_columns(layout);
		Self {
			slots: indices
				.iter()
				.map(|&index| {
					(user[index].slot, column_type(&user[index].field_type).inner_type().clone())
				})
				.collect(),
		}
	}

	pub(crate) fn encode(&self, row: &Row) -> Result<Option<EncodedKey>, ValueError> {
		let mut key = KeySerializer::new();
		let mut has_none = false;
		for (slot, key_type) in &self.slots {
			let value = row.value(*slot);
			has_none |= matches!(value, Value::None { .. });
			extend_key(&mut key, &value, key_type)?;
		}
		Ok((!has_none).then(|| key.finish()))
	}
}

pub(crate) fn ensure_join_keyable(
	layout: &RowLayout,
	key_indices: &[usize],
	fragment: impl Fn(usize) -> Fragment,
) -> Result<(), ValueError> {
	let user = user_columns(layout);
	for (key, &index) in key_indices.iter().enumerate() {
		let ty = column_type(&user[index].field_type);
		if matches!(
			ty.inner_type(),
			ValueType::Digest { .. }
				| ValueType::Any | ValueType::List(_)
				| ValueType::Record(_) | ValueType::Tuple(_)
		) {
			return Err(error!(operation::join_key_unkeyable(fragment(key), ty)));
		}
	}
	Ok(())
}

pub(crate) fn ensure_join_key_types(
	left: &RowLayout,
	left_indices: &[usize],
	right: &RowLayout,
	right_indices: &[usize],
	fragment: impl Fn(usize) -> Fragment,
) -> Result<(), ValueError> {
	let left_user = user_columns(left);
	let right_user = user_columns(right);
	for (key, (&left_index, &right_index)) in left_indices.iter().zip(right_indices.iter()).enumerate() {
		let left_ty = column_type(&left_user[left_index].field_type);
		let right_ty = column_type(&right_user[right_index].field_type);
		if common_key_type(left_ty.inner_type(), right_ty.inner_type()).is_none() {
			return Err(error!(operation::join_key_type_mismatch(
				fragment(key),
				left_ty.inner_type().clone(),
				right_ty.inner_type().clone()
			)));
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests;
