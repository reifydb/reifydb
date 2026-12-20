// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeSet, HashMap};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{
	common::WindowKind,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff, Diffs},
		flow::OperatorCapability,
	},
	internal_err, internal_error,
	key::operator::keyspace::due::CustomManagedDue,
	metrics::heap::OperatorSample,
	operator_with::{ApplyWith, WithSpan},
	state::{operator_queue::DueOperatorQueue, timer::TimerKind},
};
use reifydb_flow::error::FlowOperatorError;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::DictionaryId,
		duration::Duration,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	operator::{
		BoxedHostOperator, DERIVED_SYSTEM_COLUMNS, HostOperator, OperatorOutput,
		drops::{DropCounter, merge_drops, seal_drops},
		host::HostContext,
		join::kept::dictionary_columns,
		state::{
			due::{due_drop, managed_latest_key},
			forget_pass::{StoreForgetter, drain, drain_group, enqueue},
			seal::{
				check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted},
				ledger::{FiredAt, SealLedger},
				rule::{SEAL_GATE_STEP, SealRule},
			},
		},
	},
	timer::Timer,
};

const FORGET_PASS_BATCH: usize = 256;

pub struct ApplyOperator {
	layout: Option<RowLayout>,
	input_layout: Option<RowLayout>,
	operator: OperatorId,
	inner: BoxedHostOperator,
	seal_span: Option<Duration>,
	forget: Option<Duration>,
	member_states: Vec<OperatorId>,
	member_seal_spans: Vec<Option<Duration>>,
	input_seal: Option<Duration>,
	sealed_inserts: DropCounter,
	sealed_updates: DropCounter,
	sealed_removes: DropCounter,
}

impl ApplyOperator {
	pub fn new(
		layout: Option<RowLayout>,
		operator: OperatorId,
		inner: BoxedHostOperator,
		with: &ApplyWith,
	) -> Result<Self, ValueError> {
		let member_seal_spans = engine_member_seal_spans(with);
		Ok(Self {
			layout,
			input_layout: None,
			operator,
			inner,
			seal_span: match member_seal_spans.is_empty() {
				true => engine_seal_span(with)?,
				false => member_seal_spans.iter().copied().flatten().max(),
			},
			forget: engine_forget(with),
			member_states: with.windows.members().iter().map(|member| member.state).collect(),
			member_seal_spans,
			input_seal: input_seal(with)?,
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn with_bound_layouts(mut self) -> Result<Self, ValueError> {
		let output = self.output_layout()?;
		self.inner.bind_layouts(self.input_layout.clone(), output)?;
		Ok(self)
	}

	fn drop_sealed(&self, host: &mut dyn HostContext, mut change: Change) -> Result<Option<Change>, ValueError> {
		let Some(seal) = self.input_seal else {
			return Ok(Some(change));
		};
		if change.diffs.is_empty() {
			return Ok(Some(change));
		}
		let Some(layout) = self.input_layout.as_ref() else {
			return internal_err!("operator {} drops sealed rows without an input layout", self.operator.0);
		};
		let first_admitted = first_admitted(host, seal)?;
		let origin = change.origin.clone();
		let mut kept = Vec::with_capacity(change.diffs.len());
		for diff in change.diffs.drain(..) {
			if let Some(diff) = self.drop_sealed_diff(layout, first_admitted, &origin, diff)? {
				kept.push(diff);
			}
		}
		if kept.is_empty() {
			return Ok(None);
		}
		change.diffs = kept.into();
		Ok(Some(change))
	}

	fn drop_sealed_diff(
		&self,
		layout: &RowLayout,
		first_admitted: DateTime,
		origin: &ChangeOrigin,
		diff: Diff,
	) -> Result<Option<Diff>, ValueError> {
		let sender = diff.origin().cloned().unwrap_or_else(|| origin.clone());
		let (timed, drops) = match &diff {
			Diff::Insert {
				post,
				..
			} => (post, &self.sealed_inserts),
			Diff::Update {
				post,
				..
			} => (post, &self.sealed_updates),
			Diff::Remove {
				pre,
				..
			} => (pre, &self.sealed_removes),
		};
		let kept = kept_rows(layout, timed, first_admitted, &sender)?;
		let dropped = timed.len() - kept.len();
		if dropped == 0 {
			return Ok(Some(diff));
		}
		drops.note(dropped as u64);
		if kept.is_empty() {
			return Ok(None);
		}
		let pick = |rows: &[Row]| -> Vec<Row> { kept.iter().map(|&row| rows[row].clone()).collect() };
		Ok(Some(match diff {
			Diff::Insert {
				post,
				origin,
			} => Diff::Insert {
				post: pick(&post).into(),
				origin,
			},
			Diff::Update {
				pre,
				post,
				origin,
			} => Diff::update_with_origin(pick(&pre), pick(&post), origin),
			Diff::Remove {
				pre,
				origin,
			} => Diff::Remove {
				pre: pick(&pre).into(),
				origin,
			},
		}))
	}

	fn require_time(&self, diffs: Diffs) -> Result<Diffs, ValueError> {
		let Some(layout) = self.output_layout()? else {
			return Ok(diffs);
		};
		for diff in &diffs {
			match diff {
				Diff::Insert {
					post,
					..
				} => refuse_untimed(&layout, post, self.operator)?,
				Diff::Update {
					pre,
					post,
					..
				} => {
					refuse_untimed(&layout, pre, self.operator)?;
					refuse_untimed(&layout, post, self.operator)?;
				}
				Diff::Remove {
					pre,
					..
				} => refuse_untimed(&layout, pre, self.operator)?,
			}
		}
		Ok(diffs)
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.layout.clone().map(|layout| layout.with_system_columns(DERIVED_SYSTEM_COLUMNS)).transpose()
	}
}

impl HostOperator for ApplyOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		self.inner.capabilities()
	}

	fn seal_span(&self) -> Option<Duration> {
		self.seal_span
	}

	fn forget(&self) -> Option<Duration> {
		self.forget
	}

	fn member_states(&self) -> Vec<OperatorId> {
		self.member_states.clone()
	}

	fn member_seal_spans(&self) -> Vec<Option<Duration>> {
		self.member_seal_spans.clone()
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let changed_at = change.changed_at;
		let Some(change) = self.drop_sealed(host, change)? else {
			return Ok(OperatorOutput::all(Vec::new(), changed_at));
		};
		let out = self.inner.apply(host, change)?;
		Ok(OperatorOutput::targeted(out.diffs.try_map(|diffs| self.require_time(diffs))?, out.changed_at))
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<OperatorOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			fire_forget_pass(host, timer.due)?;
			return Ok(None);
		}
		let out = self.inner.on_timer(host, timer)?;
		out.map(|output| {
			Ok(OperatorOutput::targeted(
				output.diffs.try_map(|diffs| self.require_time(diffs))?,
				output.changed_at,
			))
		})
		.transpose()
	}

	fn sample(&self) -> Option<OperatorSample> {
		let sample = self.inner.sample().unwrap_or_default();
		let host = seal_drops(
			self.input_seal.is_some(),
			&self.sealed_inserts,
			&self.sealed_updates,
			&self.sealed_removes,
		);
		Some(sample.with_drops(merge_drops(self.operator, host, sample.drops)))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}

fn refuse_untimed(layout: &RowLayout, rows: &[Row], operator: OperatorId) -> Result<(), ValueError> {
	if rows.is_empty() {
		return Ok(());
	}
	let read = rows_layout(layout, rows)?;
	let slot = |column: SystemColumn| {
		read.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
	};
	let (time, number) = (slot(SystemColumn::Time), slot(SystemColumn::RowNumbers));
	for row in rows {
		if matches!(time.map(|slot| row.value(slot)), Some(Value::DateTime(_))) {
			continue;
		}
		let row = match number.map(|slot| row.value(slot)) {
			Some(Value::Uint64(number)) => RowNumber(number),
			other => return internal_err!("an apply output row carries no row number: {:?}", other),
		};
		return Err(FlowOperatorError::RowWithoutTime {
			operator,
			row,
		}
		.into());
	}
	Ok(())
}

fn kept_rows(
	layout: &RowLayout,
	rows: &[Row],
	first_admitted: DateTime,
	sender: &ChangeOrigin,
) -> Result<Vec<usize>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(slot) = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::Time.name())
		.map(|column| column.slot)
	else {
		return match rows.is_empty() {
			true => Ok(Vec::new()),
			false => Err(untimed(&layout, rows, 0, sender)),
		};
	};
	let mut kept = Vec::with_capacity(rows.len());
	for (index, row) in rows.iter().enumerate() {
		match row.value(slot) {
			Value::DateTime(at) if at >= first_admitted => kept.push(index),
			Value::DateTime(_) => {}
			_ => return Err(untimed(&layout, rows, index, sender)),
		}
	}
	Ok(kept)
}

fn untimed(layout: &RowLayout, rows: &[Row], index: usize, sender: &ChangeOrigin) -> ValueError {
	let number = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::RowNumbers.name())
		.map(|column| rows[index].value(column.slot));
	let row = match number {
		Some(Value::Uint64(number)) => RowNumber(number),
		other => return internal_error!("an apply input row carries no row number: {:?}", other),
	};
	match sender {
		ChangeOrigin::Flow(operator) => FlowOperatorError::RowWithoutTime {
			operator: *operator,
			row,
		}
		.into(),
		ChangeOrigin::Object(source) => {
			internal_error!("source {:?} delivered row {} without #time", source, row)
		}
	}
}

pub fn declared_layout<'a>(
	columns: impl IntoIterator<Item = (&'a str, &'a TypeConstraint)>,
) -> Result<Option<RowLayout>, ValueError> {
	let columns: Vec<(String, FieldType)> = columns
		.into_iter()
		.map(|(name, constraint)| {
			(
				name.to_string(),
				FieldType {
					value_type: constraint.get_type(),
					optional: constraint.is_optional(),
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
				},
			)
		})
		.collect();
	match columns.is_empty() {
		true => Ok(None),
		false => RowLayout::overlay(columns).map(Some),
	}
}

pub fn output_layout_of(
	parent: Option<RowLayout>,
	declared: Option<RowLayout>,
	sources: &[(String, String)],
) -> Result<Option<RowLayout>, ValueError> {
	let Some(declared) = declared else {
		return Ok(parent);
	};
	let parent_dictionaries = match &parent {
		Some(parent) => dictionary_columns(parent)?,
		None => HashMap::new(),
	};
	let parent_types: HashMap<DictionaryId, ValueType> = match &parent {
		Some(parent) => parent
			.columns()
			.iter()
			.filter(|column| matches!(column.field_type.value_type, ValueType::DictionaryId(_)))
			.filter_map(|column| {
				column.field_type.dictionary_id.map(|id| (id, column.field_type.value_type))
			})
			.collect(),
		None => HashMap::new(),
	};
	let distinct: BTreeSet<_> = parent_dictionaries.values().copied().collect();
	let mut distinct = distinct.into_iter();
	let single = match (distinct.next(), distinct.next()) {
		(Some(dictionary), None) => Some(dictionary),
		_ => None,
	};
	let columns = declared
		.columns()
		.iter()
		.map(|column| {
			let mut field_type = column.field_type.clone();
			let untagged_id = field_type.dictionary_id.is_none()
				&& matches!(field_type.value_type, ValueType::DictionaryId(_));
			let dictionary = match sources.iter().find(|(output, _)| *output == column.name) {
				Some((output, input)) if untagged_id => {
					Some(*parent_dictionaries.get(input).ok_or_else(|| {
						internal_error!(
							"output column {} keeps the dictionary of input column {}, which is missing or carries no dictionary",
							output,
							input
						)
					})?)
				}
				Some((output, input)) => {
					return internal_err!(
						"output column {} keeps the dictionary of input column {} but is not an untagged dictionary id column",
						output,
						input
					);
				}
				None if untagged_id => single,
				None => None,
			};
			if let Some(dictionary) = dictionary {
				let bound = parent_types.get(&dictionary).copied();
				if bound != Some(field_type.value_type) {
					return internal_err!(
						"output column {} declares {} but binds dictionary {} of {:?}",
						column.name,
						field_type.value_type,
						dictionary.0,
						bound
					);
				}
				field_type.dictionary_id = Some(dictionary);
			}
			Ok((column.name.clone(), field_type))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	RowLayout::overlay(columns).map(Some)
}

pub fn engine_seal_span(with: &ApplyWith) -> Result<Option<Duration>, ValueError> {
	match with.windows.one()? {
		Some((kind, _)) => Ok(window_seal_span(kind, with.drop)),
		None => Ok(with.effective_drop()?.filter(|span| !span.is_zero())),
	}
}

pub fn window_seal_span(kind: &WindowKind, drop: Option<WithSpan>) -> Option<Duration> {
	let drop_span = match drop {
		Some(WithSpan::Duration(d)) => d,
		_ => Duration::zero(),
	};
	SealRule::for_window(kind, drop_span).map(|rule| rule.seal_span().duration()).filter(|span| !span.is_zero())
}

pub fn engine_member_seal_spans(with: &ApplyWith) -> Vec<Option<Duration>> {
	with.windows.members().iter().map(|member| window_seal_span(&member.window, with.drop)).collect()
}

fn input_seal(with: &ApplyWith) -> Result<Option<Duration>, ValueError> {
	if with.windows.is_windowed() {
		return Ok(None);
	}
	with.effective_drop()
}

pub fn engine_forget(with: &ApplyWith) -> Option<Duration> {
	with.forget
}

fn fire_forget_pass(host: &mut dyn HostContext, fired: DateTime) -> Result<(), ValueError> {
	let mut retry = !drain(host, &mut StoreForgetter, FORGET_PASS_BATCH)?.queue_is_empty();
	let due = DueOperatorQueue::<CustomManagedDue>::pop_due(host, &fired.to_order(), FORGET_PASS_BATCH)?;
	retry |= due.len() == FORGET_PASS_BATCH;
	for (key, _) in due {
		let group = key.group.0;
		enqueue(host, &[group])?;
		retry |= drain_group(host, group, &mut StoreForgetter, FORGET_PASS_BATCH)?.still_queued;
		due_drop(host, &managed_latest_key(group))?;
	}
	let retry_at = fired.saturating_add(SEAL_GATE_STEP);
	let next = match retry {
		true => Some(retry_at),
		false => DueOperatorQueue::<CustomManagedDue>::earliest(host)?
			.map(|key| DateTime::from_order(key.threshold.0).max(retry_at)),
	};
	if let Some(at) = next {
		host.arm_timer(at, TimerKind::ForgetPass, &EncodedKey::new(Vec::new()))?;
	}
	Ok(())
}

#[cfg(test)]
mod tests;
