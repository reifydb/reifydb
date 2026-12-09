// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use arrow_array::RecordBatch;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{BatchChange, BatchDiffs, Change},
		flow::OperatorCapability,
	},
	metrics::heap::OperatorSample,
};
use reifydb_flow_async::{
	operator::{BatchTimedOutput, BoxedHostOperator, HostOperator, InputOrder, TimedOutput, host::HostContext},
	timer::Timer,
};
use reifydb_sdk::{error::SdkError, flow::operator::OperatorMetadata};
use reifydb_value::{
	error::ValueError,
	value::{
		duration::Duration,
		system_columns::user_columns,
		value_type::{ValueType, field::from_field},
	},
};

pub(super) struct Checked<C> {
	inner: BoxedHostOperator,
	_operator: PhantomData<fn() -> C>,
}

impl<C: OperatorMetadata> Checked<C> {
	pub(super) fn new(inner: BoxedHostOperator) -> Self {
		Self {
			inner,
			_operator: PhantomData,
		}
	}
}

fn bare(value_type: ValueType) -> ValueType {
	match value_type {
		ValueType::Option(inner) => *inner,
		other => other,
	}
}

fn check_emitted<C: OperatorMetadata>(diffs: &BatchDiffs) -> Result<(), SdkError> {
	let declared = <C as OperatorMetadata>::OUTPUT_COLUMNS;
	if declared.is_empty() {
		return Ok(());
	}
	for batch in diffs.iter().flat_map(|diff| [diff.pre(), diff.post()]).flatten() {
		check_batch::<C>(batch)?;
	}
	Ok(())
}

fn check_batch<C: OperatorMetadata>(batch: &RecordBatch) -> Result<(), SdkError> {
	let declared = <C as OperatorMetadata>::OUTPUT_COLUMNS;
	let emitted: Vec<_> = user_columns(batch).map(|(field, _)| field).collect();
	if emitted.len() != declared.len() {
		return Err(SdkError::OperatorError(format!(
			"{} emits {} columns but declares {} output columns",
			C::NAME,
			emitted.len(),
			declared.len()
		)));
	}
	for (field, column) in emitted.into_iter().zip(declared) {
		let emitted_type = from_field(field)?.value_type.map(bare);
		let declared_type = bare(column.type_constraint.get_type());
		if field.name() != column.name || emitted_type.as_ref() != Some(&declared_type) {
			return Err(SdkError::OperatorError(format!(
				"{} emits {} of {:?} but declares {} of {:?}",
				C::NAME,
				field.name(),
				emitted_type,
				column.name,
				declared_type
			)));
		}
	}
	Ok(())
}

impl<C: OperatorMetadata + 'static> HostOperator for Checked<C> {
	fn id(&self) -> OperatorId {
		self.inner.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		self.inner.capabilities()
	}

	fn input_order(&self) -> InputOrder {
		self.inner.input_order()
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		self.inner.apply(host, change)
	}

	fn takes_batches(&self) -> bool {
		self.inner.takes_batches()
	}

	fn apply_batches(
		&mut self,
		host: &mut dyn HostContext,
		change: BatchChange,
	) -> Result<BatchChange, ValueError> {
		let output = self.inner.apply_batches(host, change)?;
		check_emitted::<C>(&output.diffs)?;
		Ok(output)
	}

	fn on_timer_batches(
		&mut self,
		host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<BatchTimedOutput>, ValueError> {
		let output = self.inner.on_timer_batches(host, timer)?;
		if let Some(output) = &output {
			check_emitted::<C>(&output.diffs)?;
		}
		Ok(output)
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		self.inner.on_timer(host, timer)
	}

	fn on_tick(&mut self, host: &mut dyn HostContext) -> Result<Option<TimedOutput>, ValueError> {
		self.inner.on_tick(host)
	}

	fn batches_timers(&self) -> bool {
		self.inner.batches_timers()
	}

	fn on_timers(
		&mut self,
		host: &mut dyn HostContext,
		timers: Vec<Timer>,
	) -> Result<Vec<Option<TimedOutput>>, ValueError> {
		self.inner.on_timers(host, timers)
	}

	fn seal_span(&self) -> Option<Duration> {
		self.inner.seal_span()
	}

	fn forget(&self) -> Option<Duration> {
		self.inner.forget()
	}

	fn sample(&self) -> Option<OperatorSample> {
		self.inner.sample()
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.inner.output_layout()
	}

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		self.inner.output_dictionaries()
	}
}
