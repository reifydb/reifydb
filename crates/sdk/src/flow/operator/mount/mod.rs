// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod context;

use std::{
	backtrace::Backtrace,
	collections::HashMap,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
};

use arrow_array::RecordBatch;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{BatchChange, Change},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
};
use reifydb_flow_async::{
	operator::{BatchTimedOutput, BoxedHostOperator, HostOperator, apply::declared_schema, host::HostContext},
	timer::Timer,
};
use reifydb_runtime::fatal::{
	describe_payload, fatal, is_armed,
	report::{FatalKind, FatalReport},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		dictionary::DictionaryEntryId,
		system_columns::{row_numbers, row_times},
	},
};

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::{OperatorColumn, reads_entry_ids},
		mount::context::InProcessContext,
		timer::Timer as SdkTimer,
		view::in_process::{DictionaryValues, InProcessChangeView},
	},
};

fn run_or_abort<R>(operator: OperatorId, stage: &'static str, f: impl FnOnce() -> Result<R, SdkError>) -> R {
	match catch_unwind(AssertUnwindSafe(f)) {
		Ok(Ok(value)) => value,
		Ok(Err(e)) => {
			fatal(FatalReport::new(FatalKind::Error, format!("guest operator returned an error: {:?}", e))
				.component("flow operator")
				.with("operator", operator.0.to_string())
				.with("stage", stage)
				.backtrace(Backtrace::force_capture().to_string()))
		}
		Err(payload) if !is_armed() => resume_unwind(payload),
		Err(payload) => fatal(FatalReport::new(FatalKind::Panic, describe_payload(&payload))
			.component("flow operator")
			.with("operator", operator.0.to_string())
			.with("stage", stage)
			.backtrace(Backtrace::force_capture().to_string())),
	}
}

fn dictionary_values(
	host: &mut dyn HostContext,
	input_columns: &[OperatorColumn],
	batch: Option<&RecordBatch>,
) -> Result<DictionaryValues, ValueError> {
	let mut values = DictionaryValues::new();
	let Some(batch) = batch else {
		return Ok(values);
	};
	for (index, (field, array)) in batch.schema_ref().fields().iter().zip(batch.columns()).enumerate() {
		let view = ColumnView::try_from((array, field.as_ref()))?;
		let ViewData::DictionaryId {
			dictionary_id: Some(dictionary),
			..
		} = view.data
		else {
			continue;
		};
		if reads_entry_ids(input_columns, field.name()) {
			continue;
		}
		let mut ids: Vec<DictionaryEntryId> = (0..view.len())
			.filter(|&row| view.is_defined(row))
			.filter_map(|row| match view.get_value(row) {
				Value::DictionaryId(id) => Some(id),
				_ => None,
			})
			.collect();
		ids.sort_unstable();
		ids.dedup();
		let found = host.dictionary_get(dictionary, &ids)?;
		let entries = ids
			.into_iter()
			.zip(found)
			.filter_map(|(id, value)| value.map(|value| (id, value)))
			.collect::<HashMap<_, _>>();
		values.insert(index, entries);
	}
	Ok(values)
}

pub fn mount<C: MountedOperator + OperatorMetadata + 'static>(
	logic: C,
	operator: OperatorId,
	capabilities: &'static [OperatorCapability],
) -> BoxedHostOperator {
	Box::new(GuestAdapter {
		logic,
		operator,
		capabilities,
		input_columns: C::INPUT_COLUMNS,
		output_columns: C::OUTPUT_COLUMNS,
	})
}

struct GuestAdapter<C> {
	logic: C,
	operator: OperatorId,
	capabilities: &'static [OperatorCapability],
	input_columns: &'static [OperatorColumn],
	output_columns: &'static [OperatorColumn],
}

impl<C: MountedOperator + 'static> HostOperator for GuestAdapter<C> {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		self.capabilities
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		declared_schema(self.output_columns.iter().map(|column| (column.name, &column.type_constraint)))
			.map(|schema| RowLayout::from_schema(&schema))
			.transpose()
	}

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		self.output_columns
			.iter()
			.filter_map(|column| {
				column.dictionary_of.map(|input| (column.name.to_string(), input.to_string()))
			})
			.collect()
	}

	fn apply(&mut self, _host: &mut dyn HostContext, _change: Change) -> Result<Change, ValueError> {
		internal_err!("mounted operator {} takes batches through its apply operator", self.operator.0)
	}

	fn takes_batches(&self) -> bool {
		true
	}

	fn apply_batches(
		&mut self,
		host: &mut dyn HostContext,
		change: BatchChange,
	) -> Result<BatchChange, ValueError> {
		for batch in change.diffs.iter().flat_map(|diff| [diff.pre(), diff.post()]).flatten() {
			row_numbers(batch)?;
			row_times(batch)?;
		}
		let version = change.version;
		let changed_at = change.changed_at;
		let values = change
			.diffs
			.iter()
			.map(|diff| {
				Ok([
					dictionary_values(host, self.input_columns, diff.pre())?,
					dictionary_values(host, self.input_columns, diff.post())?,
				])
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let mut ctx = InProcessContext::new(host, self.operator);
		{
			let view = InProcessChangeView::new(&change, &values);
			let logic = &mut self.logic;
			run_or_abort(self.operator, "apply", || logic.apply(&mut ctx, view));
		}
		let diffs = ctx.take_diffs();
		Ok(BatchChange::from_flow(self.operator, version, diffs, changed_at))
	}

	fn on_timer_batches(
		&mut self,
		host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<BatchTimedOutput>, ValueError> {
		let due = timer.due;
		let mut ctx = InProcessContext::new(host, self.operator);
		{
			let logic = &mut self.logic;
			run_or_abort(self.operator, "on_timer", || {
				logic.on_timer(
					&mut ctx,
					SdkTimer {
						due,
						kind: timer.kind,
						key: timer.key.as_ref(),
					},
				)
			});
		}
		let diffs = ctx.take_diffs();
		if diffs.is_empty() {
			return Ok(None);
		}
		Ok(Some(BatchTimedOutput::new(diffs, due)))
	}

	fn sample(&self) -> Option<OperatorSample> {
		self.logic.sample()
	}
}

#[cfg(test)]
mod tests;
