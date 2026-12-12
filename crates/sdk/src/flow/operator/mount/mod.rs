// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod context;

use std::{
	backtrace::Backtrace,
	collections::HashMap,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
};

use reifydb_codec::{
	row::{layout::RowLayout, view::Row},
	tag::ValueKind,
};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
};
use reifydb_flow_async::{
	operator::{BoxedHostOperator, HostOperator, TimedOutput, apply::declared_layout, host::HostContext},
	timer::Timer,
};
use reifydb_runtime::fatal::{
	describe_payload, fatal, is_armed,
	report::{FatalKind, FatalReport},
};
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::{
			operator::{OperatorColumn, reads_entry_ids},
			sink::emitted_types,
		},
		mount::context::InProcessContext,
		timer::Timer as SdkTimer,
		view::in_process::{DictionaryValues, InProcessChangeView, entry_ids},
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
	layout: &RowLayout,
	rows: Option<&[Row]>,
) -> Result<DictionaryValues, ValueError> {
	let mut values = DictionaryValues::new();
	let Some(rows) = rows else {
		return Ok(values);
	};
	for (position, column) in layout.columns().iter().enumerate() {
		let is_dictionary = matches!(column.field_type.value_type, ValueType::DictionaryId(_));
		let Some(dictionary) = column.field_type.dictionary_id.filter(|_| is_dictionary) else {
			continue;
		};
		if reads_entry_ids(input_columns, &column.name) {
			continue;
		}
		let ids = entry_ids(rows, column, position)?;
		let found = host.dictionary_get(dictionary, &ids)?;
		let entries = ids
			.into_iter()
			.zip(found)
			.filter_map(|(id, value)| value.map(|value| (id, value)))
			.collect::<HashMap<_, _>>();
		values.insert(position, entries);
	}
	Ok(values)
}

fn check_emitted<C: OperatorMetadata>(emitted: &[&[(&str, ValueKind, bool)]]) -> Result<(), SdkError> {
	let declared = C::OUTPUT_COLUMNS;
	if declared.is_empty() {
		return Ok(());
	}
	for columns in emitted {
		if columns.len() != declared.len() {
			return Err(SdkError::DeclarationMismatch(format!(
				"{} emits {} columns but declares {} output columns",
				C::NAME,
				columns.len(),
				declared.len()
			)));
		}
		let emitted_types = emitted_types(columns, declared)?;
		for (((name, _, optional), emitted_type), column) in columns.iter().zip(emitted_types).zip(declared) {
			let declared_type = column.type_constraint.get_type();
			if *name != column.name || emitted_type != declared_type {
				return Err(SdkError::DeclarationMismatch(format!(
					"{} emits {} of {:?} but declares {} of {:?}",
					C::NAME,
					name,
					emitted_type,
					column.name,
					declared_type
				)));
			}
			let declared_optional = column.type_constraint.is_optional();
			if *optional != declared_optional {
				return Err(SdkError::DeclarationMismatch(format!(
					"{} emits {} with optional {} but declares {} with optional {}",
					C::NAME,
					name,
					optional,
					column.name,
					declared_optional
				)));
			}
		}
	}
	Ok(())
}

fn check_inputs<C: OperatorMetadata>(layout: &RowLayout) -> Result<(), SdkError> {
	for column in C::INPUT_COLUMNS {
		let declared_optional = column.type_constraint.is_optional();
		let arrives_optional = layout
			.columns()
			.iter()
			.any(|arriving| arriving.name == column.name && arriving.field_type.optional);
		if arrives_optional && !declared_optional {
			return Err(SdkError::DeclarationMismatch(format!(
				"{} receives {} with optional true but declares {} with optional false",
				C::NAME,
				column.name,
				column.name
			)));
		}
	}
	Ok(())
}

fn diff_side(diff: &Diff, post: bool) -> Option<&[Row]> {
	match post {
		true => diff.post().map(|rows| &**rows),
		false => diff.pre().map(|rows| &**rows),
	}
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
		input: None,
	})
}

struct GuestAdapter<C> {
	logic: C,
	operator: OperatorId,
	capabilities: &'static [OperatorCapability],
	input_columns: &'static [OperatorColumn],
	output_columns: &'static [OperatorColumn],
	input: Option<RowLayout>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> HostOperator for GuestAdapter<C> {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		self.capabilities
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		declared_layout(self.output_columns.iter().map(|column| (column.name, &column.type_constraint)))
	}

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		self.output_columns
			.iter()
			.filter_map(|column| {
				column.dictionary_of.map(|input| (column.name.to_string(), input.to_string()))
			})
			.collect()
	}

	fn bind_layouts(&mut self, input: Option<RowLayout>, _output: Option<RowLayout>) -> Result<(), ValueError> {
		if let Some(layout) = input.as_ref() {
			check_inputs::<C>(layout)?;
		}
		self.input = input;
		Ok(())
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let empty = RowLayout::empty();
		let layout = match self.input.as_ref() {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => return internal_err!("mounted operator {} has no input layout", self.operator.0),
		};
		let values = change
			.diffs
			.iter()
			.map(|diff| {
				Ok([
					dictionary_values(host, self.input_columns, layout, diff_side(diff, false))?,
					dictionary_values(host, self.input_columns, layout, diff_side(diff, true))?,
				])
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let view = InProcessChangeView::new(&change, layout, &values)?;
		let mut ctx = InProcessContext::new(host, self.operator, self.output_columns);
		{
			let logic = &mut self.logic;
			run_or_abort(self.operator, "apply", || logic.apply(&mut ctx, view));
		}
		check_emitted::<C>(&ctx.take_emitted())?;
		let diffs = ctx.take_diffs();
		Ok(Change::from_flow(self.operator, version, diffs, changed_at))
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		let due = timer.due;
		let mut ctx = InProcessContext::new(host, self.operator, self.output_columns);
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
		check_emitted::<C>(&ctx.take_emitted())?;
		let diffs = ctx.take_diffs();
		if diffs.is_empty() {
			return Ok(None);
		}
		Ok(Some(TimedOutput::new(diffs, due)))
	}

	fn sample(&self) -> Option<OperatorSample> {
		self.logic.sample()
	}
}

#[cfg(test)]
mod tests;
