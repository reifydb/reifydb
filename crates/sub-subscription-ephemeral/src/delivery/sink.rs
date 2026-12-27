// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, iter::once, mem, sync::Arc};

use reifydb_codec::{
	frame::enum_names::name_enums,
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
};
use reifydb_flow::operator::source::decode_change;
use reifydb_flow_async::operator::{HostOperator, OperatorOutput, host::HostContext};
use reifydb_model::{
	interface::{
		catalog::{flow::OperatorId, id::ephemeral_subscription::EphemeralSubscriptionId},
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err, internal_error,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, row_number::RowNumber, sumtype::SumTypeId, system_columns::SystemColumn},
};

use crate::delivery::{
	DeliveryBuffer,
	buffer::{HeldAge, HeldRow, RowsEvent, SubscriptionBuffer},
};

pub struct EnumNames(HashMap<SumTypeId, (String, HashMap<u8, String>)>);

impl EnumNames {
	pub fn new(names: HashMap<SumTypeId, (String, HashMap<u8, String>)>) -> Self {
		Self(names)
	}

	fn apply(&self, layout: RowLayout, rows: Vec<Row>) -> Result<(RowLayout, Vec<Row>), ValueError> {
		name_enums(&layout, rows, &self.0)
	}
}

pub struct EphemeralSinkPlan {
	operator: OperatorId,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	keep: Vec<SystemColumn>,
	names: EnumNames,
	delivery: Arc<DeliveryBuffer>,
}

pub struct EphemeralSinkSubscriptionOperator {
	plan: Arc<EphemeralSinkPlan>,
	buffer: Arc<Mutex<SubscriptionBuffer>>,
	input_layout: Option<RowLayout>,
	pending: Vec<RowsEvent>,
}

impl EphemeralSinkSubscriptionOperator {
	pub fn new(
		operator: OperatorId,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		named_system_columns: &[SystemColumn],
		names: EnumNames,
		delivery: Arc<DeliveryBuffer>,
		buffer: Arc<Mutex<SubscriptionBuffer>>,
	) -> Self {
		Self {
			plan: Arc::new(EphemeralSinkPlan {
				operator,
				ephemeral_subscription_id,
				keep: once(SystemColumn::RowNumbers)
					.chain(named_system_columns.iter().copied())
					.collect(),
				names,
				delivery,
			}),
			buffer,
			input_layout: None,
			pending: Vec::new(),
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}
}

impl EphemeralSinkPlan {
	fn delivered(&self, layout: &RowLayout, rows: &[Row]) -> Result<Vec<HeldRow>, ValueError> {
		let numbers = staged_row_numbers(layout, rows)?;
		let time = layout
			.columns()
			.iter()
			.find(|column| column.name == SystemColumn::Time.name())
			.map(|column| column.slot);
		let ages = rows
			.iter()
			.zip(numbers)
			.map(|(row, number)| {
				Ok(HeldAge {
					time: time.map(|slot| row_time(row, slot)).transpose()?.flatten(),
					row: number,
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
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
		let (kept, rows) = self.names.apply(kept, rows.to_vec())?;
		let layout = Arc::new(kept);
		Ok(ages.into_iter()
			.zip(rows)
			.map(|(age, row)| HeldRow {
				age,
				layout: layout.clone(),
				row,
			})
			.collect())
	}
}

fn row_time(row: &Row, slot: RowSlot) -> Result<Option<DateTime>, ValueError> {
	match row.value(slot) {
		Value::DateTime(time) => Ok(Some(time)),
		Value::None {
			..
		} => Ok(None),
		other => internal_err!("system column {} holds {:?}", SystemColumn::Time.name(), other),
	}
}

pub(crate) fn staged_row_numbers(layout: &RowLayout, rows: &[Row]) -> Result<Vec<RowNumber>, ValueError> {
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

impl HostOperator for EphemeralSinkSubscriptionOperator {
	fn id(&self) -> OperatorId {
		self.plan.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let empty = RowLayout::empty();
		let input = match &self.input_layout {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => return internal_err!("subscription sink {} has no input layout", self.plan.operator.0),
		};
		let (layout, change) = decode_change(host, input, change)?;
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.pending.extend(self
					.plan
					.delivered(&rows_layout(&layout, post)?, post)?
					.into_iter()
					.map(RowsEvent::Appeared)),
				Diff::Update {
					post,
					..
				} => self.pending.extend(self
					.plan
					.delivered(&rows_layout(&layout, post)?, post)?
					.into_iter()
					.map(RowsEvent::Changed)),
				Diff::Remove {
					pre,
					..
				} => self.pending.extend(self
					.plan
					.delivered(&rows_layout(&layout, pre)?, pre)?
					.into_iter()
					.map(RowsEvent::Vanished)),
			}
		}
		if host.batch_place().more {
			return Ok(OperatorOutput::all(Vec::new(), change.changed_at));
		}
		let commit = self.buffer.lock().apply(mem::take(&mut self.pending));
		if !commit.is_empty() {
			self.plan.delivery.push(self.plan.ephemeral_subscription_id, commit);
		}

		Ok(OperatorOutput::all(Vec::new(), change.changed_at))
	}
}
