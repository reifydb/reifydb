// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	iter::once,
	sync::Arc,
};

use arrow_array::{Array, LargeStringArray, RecordBatch, UInt8Array};
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	interface::{
		catalog::{flow::OperatorId, id::subscription::SubscriptionId},
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err, internal_error,
	metrics::heap::HeapSize,
	value::batch::batch_with,
};
use reifydb_flow::operator::source::decode_change;
use reifydb_flow_async::operator::{HostOperator, host::HostContext};
use reifydb_macro::operator_state;
use reifydb_routine_abi::value_call::{collect_batch, rows_layout};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		diff_type::DiffType,
		row_number::RowNumber,
		sumtype::SumTypeId,
		system_columns::{SystemColumn, system_column},
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::delivery::DeliveryBuffer;

#[operator_state]
#[derive(Debug, Clone, Default, HeapSize)]
struct DeliveredState {
	rows: BTreeSet<RowNumber>,
}

pub struct EnumNames(HashMap<SumTypeId, (String, HashMap<u8, String>)>);

impl EnumNames {
	pub fn new(names: HashMap<SumTypeId, (String, HashMap<u8, String>)>) -> Self {
		Self(names)
	}

	fn apply(&self, batch: RecordBatch) -> Result<RecordBatch, ValueError> {
		if self.0.is_empty() {
			return Ok(batch);
		}
		let schema = batch.schema();
		let mut columns = Vec::with_capacity(batch.num_columns());
		for (field, array) in schema.fields().iter().zip(batch.columns()) {
			let field_type = from_field(field)?;
			let Some((r#enum, variants)) = field_type.sumtype.and_then(|id| self.0.get(&id)) else {
				columns.push((field.clone(), array.clone()));
				continue;
			};
			let tags = array
				.as_any()
				.downcast_ref::<UInt8Array>()
				.ok_or_else(|| internal_error!("sumtype tag column {} is not uint64", field.name()))?;
			let names = tags
				.iter()
				.map(|tag| {
					tag.map(|tag| {
						variants.get(&tag).map(String::as_str).ok_or_else(|| {
							internal_error!(
								"tag {tag} of {} is outside its variants",
								field.name()
							)
						})
					})
					.transpose()
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			let enum_type = ValueType::Enum(r#enum.clone());
			let enum_type = FieldType::from(match field_type.value_type {
				Some(ValueType::Option(_)) => ValueType::Option(Box::new(enum_type)),
				_ => enum_type,
			});
			let name = field.name().strip_suffix("_tag").unwrap_or(field.name());
			columns.push((
				Arc::new(to_field(name, &enum_type)),
				Arc::new(LargeStringArray::from(names)) as _,
			));
		}
		batch_with(&schema, columns, batch.num_rows())
	}
}

pub struct EphemeralSinkPlan {
	operator: OperatorId,
	subscription_id: SubscriptionId,
	keep: Vec<SystemColumn>,
	names: EnumNames,
	delivery: Arc<DeliveryBuffer>,
}

pub struct EphemeralSinkSubscriptionOperator {
	plan: Arc<EphemeralSinkPlan>,
	state: DeliveredState,
	input_layout: Option<RowLayout>,
}

impl EphemeralSinkSubscriptionOperator {
	pub fn new(
		operator: OperatorId,
		subscription_id: SubscriptionId,
		named_system_columns: &[SystemColumn],
		names: EnumNames,
		delivery: Arc<DeliveryBuffer>,
	) -> Self {
		Self {
			plan: Arc::new(EphemeralSinkPlan {
				operator,
				subscription_id,
				keep: once(SystemColumn::RowNumbers)
					.chain(named_system_columns.iter().copied())
					.collect(),
				names,
				delivery,
			}),
			state: DeliveredState::default(),
			input_layout: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}
}

impl EphemeralSinkPlan {
	fn stage(&self, layout: &RowLayout, rows: &[Row], op: DiffType) -> Result<(), ValueError> {
		let kept = RowLayout::new(
			layout.columns()
				.iter()
				.filter(|column| {
					SystemColumn::from_name(&column.name)
						.is_none_or(|system| self.keep.contains(&system))
				})
				.cloned()
				.collect(),
		);
		let batch = self.names.apply(collect_batch(&kept, rows)?)?;
		reifydb_assertions! {
			assert!(
				batch.num_rows() == 0 || system_column(&batch, SystemColumn::RowNumbers).is_some(),
				"a staged change batch carries no row numbers for {} rows, so a subscriber could not \
				 identify which entity changed and would leak or drop rows",
				batch.num_rows()
			);
		}
		self.delivery.push(self.subscription_id, op, batch);
		Ok(())
	}
}

fn staged_row_numbers(layout: &RowLayout, rows: &[Row]) -> Result<Vec<RowNumber>, ValueError> {
	if rows.is_empty() {
		return Ok(Vec::new());
	}
	let slot: RowSlot = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::RowNumbers.name())
		.map(|column| column.slot)
		.ok_or_else(|| internal_error!("system column {} is missing", SystemColumn::RowNumbers.name()))?;
	rows.iter()
		.map(|row| match row.value(slot) {
			Value::Uint64(number) => Ok(RowNumber(number)),
			other => Err(internal_error!("system column #row_number holds {:?}", other)),
		})
		.collect()
}

fn pick(rows: &[Row], indices: &[usize]) -> Vec<Row> {
	indices.iter().map(|&index| rows[index].clone()).collect()
}

impl HostOperator for EphemeralSinkSubscriptionOperator {
	fn id(&self) -> OperatorId {
		self.plan.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let empty = RowLayout::empty();
		let input = match &self.input_layout {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => return internal_err!("subscription sink {} has no input layout", self.plan.operator.0),
		};
		let (layout, change) = decode_change(host, input, change)?;
		let plan = self.plan.clone();
		let state = &mut self.state;

		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => plan.apply_insert(state, &rows_layout(&layout, post)?, post)?,
				Diff::Update {
					pre,
					post,
					..
				} => plan.apply_update(
					state,
					(&rows_layout(&layout, pre)?, pre),
					(&rows_layout(&layout, post)?, post),
				)?,
				Diff::Remove {
					pre,
					..
				} => plan.apply_remove(state, &rows_layout(&layout, pre)?, pre)?,
			}
		}

		Ok(Change::from_flow(plan.operator, change.version, Vec::new(), change.changed_at))
	}
}

impl EphemeralSinkPlan {
	fn apply_insert(&self, state: &mut DeliveredState, layout: &RowLayout, post: &[Row]) -> Result<(), ValueError> {
		let row_count = post.len();
		let post_row_numbers = staged_row_numbers(layout, post)?;
		let mut new_indices: Vec<usize> = Vec::with_capacity(row_count);
		for (row_idx, &row_number) in post_row_numbers.iter().enumerate().take(row_count) {
			if state.rows.insert(row_number) {
				new_indices.push(row_idx);
			}
		}
		reifydb_assertions! {
			assert!(
				new_indices.len() <= row_count,
				"insert staged more rows than the diff carried, so a subscriber would receive phantom \
				 inserts not present in the source change (new_indices={}, row_count={row_count})",
				new_indices.len()
			);
		}
		if new_indices.len() == row_count {
			self.stage(layout, post, DiffType::Insert)?;
		} else if !new_indices.is_empty() {
			self.stage(layout, &pick(post, &new_indices), DiffType::Insert)?;
		}
		Ok(())
	}

	fn apply_update(
		&self,
		state: &mut DeliveredState,
		(pre_layout, pre): (&RowLayout, &[Row]),
		(layout, post): (&RowLayout, &[Row]),
	) -> Result<(), ValueError> {
		let row_count = post.len();
		let pre_row_numbers = staged_row_numbers(pre_layout, pre)?;
		let post_row_numbers = staged_row_numbers(layout, post)?;
		let mut update_indices: Vec<usize> = Vec::new();
		let mut insert_indices: Vec<usize> = Vec::new();
		for row_idx in 0..row_count {
			let pre_rn = pre_row_numbers[row_idx];
			let post_rn = post_row_numbers[row_idx];
			reifydb_assertions! {
				assert!(
					pre_rn == post_rn,
					"an update renumbered a row from {} to {}, but a subscriber keys its state on the \
					 row number and would keep the old row forever while treating the new one as an \
					 unrelated insert",
					pre_rn.value(),
					post_rn.value()
				);
			}
			if state.rows.contains(&pre_rn) {
				update_indices.push(row_idx);
			} else {
				state.rows.insert(post_rn);
				insert_indices.push(row_idx);
			}
		}
		reifydb_assertions! {
			assert!(
				update_indices.len() + insert_indices.len() == row_count,
				"update classification dropped or double-counted a post row, so a subscriber would miss a \
				 change or see it twice; every post row must be exactly one of update-or-insert \
				 (update={}, insert={}, row_count={row_count})",
				update_indices.len(),
				insert_indices.len()
			);
		}
		if !update_indices.is_empty() {
			self.stage(layout, &pick(post, &update_indices), DiffType::Update)?;
		}
		if !insert_indices.is_empty() {
			self.stage(layout, &pick(post, &insert_indices), DiffType::Insert)?;
		}
		Ok(())
	}

	fn apply_remove(&self, state: &mut DeliveredState, layout: &RowLayout, pre: &[Row]) -> Result<(), ValueError> {
		let row_count = pre.len();
		let pre_row_numbers = staged_row_numbers(layout, pre)?;
		let mut remove_indices: Vec<usize> = Vec::new();
		for (row_idx, pre_rn) in pre_row_numbers.iter().enumerate().take(row_count) {
			if state.rows.remove(pre_rn) {
				remove_indices.push(row_idx);
			}
		}
		if !remove_indices.is_empty() {
			self.stage(layout, &pick(pre, &remove_indices), DiffType::Remove)?;
		}
		Ok(())
	}
}
