// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod shape;

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer},
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{OVERLAY_INLINE_CAP, Row, RowBase, RowSlot},
	},
};
use reifydb_flow::{pick::BoundPick, time_domain::JoinTime};
use reifydb_model::{
	error::diagnostic::operation,
	internal_error,
	value::{group::common_key_type, key::extend_key},
};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};
use smallvec::SmallVec;

use crate::vm::volcano::join::common::shape::JoinSides;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum JoinMode {
	Inner,
	Left,
}

pub(crate) fn user_columns(layout: &RowLayout) -> Vec<&LayoutColumn> {
	layout.columns().iter().filter(|column| !column.name.starts_with('#')).collect()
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
	time: JoinTime,
}

impl JoinShape {
	pub(crate) fn new(
		left: &RowLayout,
		right: &RowLayout,
		alias: &Option<Fragment>,
		excluded_right: &[usize],
		mode: JoinMode,
		time: JoinTime,
	) -> Result<Self, ValueError> {
		JoinSides {
			left,
			right,
			alias,
			excluded_right: excluded_right.iter().copied().collect(),
			mode,
			time,
		}
		.bind()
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
			let left = left.datetime(left_time);
			let right = right.and_then(|right| right.datetime(right_time));
			let picked = match (self.time, left, right) {
				(JoinTime::Newer, Some(left), Some(right)) => Some(left.max(right)),
				(JoinTime::Newer, left, _) | (JoinTime::Left, left, _) => left,
				(JoinTime::Right, left, right) => right.or(left),
			};
			overlay.push(match picked {
				Some(time) => Value::DateTime(time),
				None => Value::none_of(ValueType::DateTime),
			});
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

pub(crate) fn list_passing(
	shape: &JoinShape,
	condition: &mut JoinCondition,
	left: &Row,
	right: &[Row],
	matches: Vec<usize>,
	statement: &StatementContext,
) -> Result<Vec<usize>, ValueError> {
	if condition.is_empty() {
		return Ok(matches);
	}
	let mut passing = Vec::with_capacity(matches.len());
	for index in matches {
		let joined = shape.join(left, Some(&right[index]), 0)?;
		if condition.holds(&joined, statement)? {
			passing.push(index);
		}
	}
	Ok(passing)
}

pub(crate) fn pick_match(pick: &BoundPick, right: &[Row], matches: Vec<usize>) -> Result<Vec<usize>, ValueError> {
	let rows: Vec<&Row> = matches.iter().map(|&index| &right[index]).collect();
	Ok(pick.winner(&rows)?.map(|winner| matches[winner]).into_iter().collect())
}

pub(crate) struct JoinKey {
	slots: Vec<(RowSlot, ValueType)>,
}

impl JoinKey {
	pub(crate) fn new(layout: &RowLayout, indices: &[usize]) -> Self {
		let user = user_columns(layout);
		let slots = key_slots(&user, indices);
		Self {
			slots,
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

fn key_slots(user: &[&LayoutColumn], indices: &[usize]) -> Vec<(RowSlot, ValueType)> {
	indices.iter().map(|&index| (user[index].slot, user[index].field_type.value_type.clone())).collect()
}

pub(crate) fn split_bound<T>(bound: Result<T, ValueError>) -> (Option<T>, Option<ValueError>) {
	match bound {
		Ok(keys) => (Some(keys), None),
		Err(error) => (None, Some(error)),
	}
}

pub(crate) fn ensure_join_keyable(
	layout: &RowLayout,
	key_indices: &[usize],
	fragment: impl Fn(usize) -> Fragment,
) -> Result<(), ValueError> {
	let user = user_columns(layout);
	refuse_unkeyable(&user, key_indices, fragment)
}

fn refuse_unkeyable<F>(user: &[&LayoutColumn], key_indices: &[usize], fragment: F) -> Result<(), ValueError>
where
	F: Fn(usize) -> Fragment,
{
	for (key, &index) in key_indices.iter().enumerate() {
		let ty = user[index].field_type.value_type.clone();
		if matches!(
			ty,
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
	let left_types = key_types(&left_user, left_indices);
	let right_types = key_types(&right_user, right_indices);
	refuse_mismatch(&left_types, &right_types, fragment)
}

fn key_types<'a>(user: &[&'a LayoutColumn], indices: &[usize]) -> Vec<&'a ValueType> {
	indices.iter().map(|&index| &user[index].field_type.value_type).collect()
}

fn refuse_mismatch<F>(left_types: &[&ValueType], right_types: &[&ValueType], fragment: F) -> Result<(), ValueError>
where
	F: Fn(usize) -> Fragment,
{
	for (key, (&left_ty, &right_ty)) in left_types.iter().zip(right_types).enumerate() {
		if common_key_type(left_ty, right_ty).is_none() {
			return Err(error!(operation::join_key_type_mismatch(
				fragment(key),
				left_ty.clone(),
				right_ty.clone()
			)));
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests;
