// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, sync::Arc};

use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_codec::{key::encoded::EncodedKey, row::layout::RowLayout};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	key::operator::keyspace::due::CustomManagedDue,
	metrics::heap::OperatorSample,
	operator_with::{ApplyWith, WithSpan},
	state::timer::TimerKind,
	value::{batch::select::filter, column::builder::ColumnBuilder},
};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		datetime::DateTime,
		duration::Duration,
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};

use crate::{
	operator::{
		BoxedHostOperator, DERIVED_SYSTEM_COLUMNS, HostOperator, TimedOutput,
		drops::{DropCounter, merge_drops, seal_drops},
		host::HostContext,
		join::kept::dictionary_columns,
		stamp_output_created,
		state::{
			due::{due_drop, due_entries, due_next_above, managed_due_group, managed_latest_key},
			forget_pass::{StoreForgetter, drain, drain_group, enqueue},
			seal::{
				check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted, kept_from},
				ledger::{FiredAt, SealLedger},
				rule::{SEAL_GATE_STEP, SealRule},
			},
		},
	},
	timer::Timer,
};

const FORGET_PASS_BATCH: usize = 256;

pub struct ApplyOperator {
	schema: Option<SchemaRef>,
	operator: OperatorId,
	inner: BoxedHostOperator,
	seal_span: Option<Duration>,
	forget: Option<Duration>,
	input_seal: Option<Duration>,
	sealed_inserts: DropCounter,
	sealed_updates: DropCounter,
	sealed_removes: DropCounter,
}

impl ApplyOperator {
	pub fn new(
		schema: Option<SchemaRef>,
		operator: OperatorId,
		inner: BoxedHostOperator,
		with: &ApplyWith,
	) -> Result<Self, ValueError> {
		Ok(Self {
			schema,
			operator,
			inner,
			seal_span: engine_seal_span(with)?,
			forget: engine_forget(with),
			input_seal: input_seal(with)?,
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
	}

	fn drop_sealed(&self, host: &mut dyn HostContext, mut change: Change) -> Result<Option<Change>, ValueError> {
		let Some(seal) = self.input_seal else {
			return Ok(Some(change));
		};
		if change.diffs.is_empty() {
			return Ok(Some(change));
		}
		let first_admitted = first_admitted(host, seal)?;
		let mut kept = Vec::with_capacity(change.diffs.len());
		for diff in change.diffs.drain(..) {
			if let Some(diff) = self.drop_sealed_diff(first_admitted, diff)? {
				kept.push(diff);
			}
		}
		if kept.is_empty() {
			return Ok(None);
		}
		change.diffs = kept.into();
		Ok(Some(change))
	}

	fn drop_sealed_diff(&self, first_admitted: DateTime, diff: Diff) -> Result<Option<Diff>, ValueError> {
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
		let kept = kept_from(first_admitted, timed)?;
		if kept.dropped == 0 {
			return Ok(Some(diff));
		}
		drops.note(kept.dropped);
		if kept.dropped as usize == timed.num_rows() {
			return Ok(None);
		}
		let mask = kept.mask.values();
		Ok(Some(match diff {
			Diff::Insert {
				post,
				origin,
			} => Diff::Insert {
				post: filter(&post, mask)?,
				origin,
			},
			Diff::Update {
				pre,
				post,
				origin,
			} => Diff::Update {
				pre: filter(&pre, mask)?,
				post: filter(&post, mask)?,
				origin,
			},
			Diff::Remove {
				pre,
				origin,
			} => Diff::Remove {
				pre: filter(&pre, mask)?,
				origin,
			},
		}))
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.schema
			.as_deref()
			.map(|schema| RowLayout::from_schema(schema)?.with_system_columns(DERIVED_SYSTEM_COLUMNS))
			.transpose()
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

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let changed_at = change.changed_at;
		let version = change.version;
		let Some(change) = self.drop_sealed(host, change)? else {
			return Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at));
		};
		let mut out = self.inner.apply(host, change)?;
		stamp_output_created(&mut out.diffs, changed_at)?;
		Ok(out)
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			fire_forget_pass(host, timer.due)?;
			return Ok(None);
		}
		let due = timer.due;
		let mut out = self.inner.on_timer(host, timer)?;
		if let Some(output) = out.as_mut() {
			stamp_output_created(&mut output.diffs, due)?;
		}
		Ok(out)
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

pub fn declared_schema<'a>(columns: impl IntoIterator<Item = (&'a str, &'a TypeConstraint)>) -> Option<SchemaRef> {
	let fields: Vec<FieldRef> = columns
		.into_iter()
		.map(|(name, constraint)| ColumnBuilder::with_capacity(constraint.get_type(), 0).finish(name).0)
		.collect();
	(!fields.is_empty()).then(|| Arc::new(Schema::new(fields)))
}

pub fn output_schema_of(
	parent: Option<SchemaRef>,
	declared: Option<SchemaRef>,
) -> Result<Option<SchemaRef>, ValueError> {
	let Some(declared) = declared else {
		return Ok(parent);
	};
	let dictionaries: BTreeSet<_> = match &parent {
		Some(parent) => dictionary_columns(parent)?.into_values().collect(),
		None => BTreeSet::new(),
	};
	let mut dictionaries = dictionaries.into_iter();
	let (Some(dictionary), None) = (dictionaries.next(), dictionaries.next()) else {
		return Ok(Some(declared));
	};
	let fields = declared
		.fields()
		.iter()
		.map(|field| {
			let mut field_type = from_field(field)?;
			let untagged_id = field_type.dictionary_id.is_none()
				&& field_type
					.value_type
					.as_ref()
					.is_some_and(|t| *t.inner_type() == ValueType::DictionaryId);
			if !untagged_id {
				return Ok(field.clone());
			}
			field_type.dictionary_id = Some(dictionary);
			Ok(Arc::new(to_field(field.name(), &field_type)))
		})
		.collect::<Result<Vec<FieldRef>, ValueError>>()?;
	Ok(Some(Arc::new(Schema::new(fields))))
}

pub fn engine_seal_span(with: &ApplyWith) -> Result<Option<Duration>, ValueError> {
	let span = match &with.window {
		Some(kind) => {
			let drop_span = match with.drop {
				Some(WithSpan::Duration(d)) => d,
				_ => Duration::zero(),
			};
			SealRule::for_window(kind, drop_span).map(|rule| rule.seal_span().duration())
		}
		None => with.effective_drop()?,
	};
	Ok(span.filter(|span| !span.is_zero()))
}

fn input_seal(with: &ApplyWith) -> Result<Option<Duration>, ValueError> {
	if with.window.is_some() {
		return Ok(None);
	}
	with.effective_drop()
}

pub fn engine_forget(with: &ApplyWith) -> Option<Duration> {
	with.forget
}

fn fire_forget_pass(host: &mut dyn HostContext, fired: DateTime) -> Result<(), ValueError> {
	let mut retry = !drain(host, &mut StoreForgetter, FORGET_PASS_BATCH)?.queue_is_empty();
	let due = due_entries::<CustomManagedDue, Vec<u8>>(host, fired.to_order(), None, FORGET_PASS_BATCH)?;
	retry |= due.len() == FORGET_PASS_BATCH;
	for (key, _) in due {
		let group = managed_due_group(&key)?;
		enqueue(host, &[group])?;
		retry |= drain_group(host, group, &mut StoreForgetter, FORGET_PASS_BATCH)?.still_queued;
		due_drop(host, &key)?;
		due_drop(host, &managed_latest_key(group))?;
	}
	let retry_at = fired.saturating_add(SEAL_GATE_STEP);
	let next = match retry {
		true => Some(retry_at),
		false => due_next_above::<CustomManagedDue>(host, fired.to_order())?
			.map(|order| DateTime::from_order(order).max(retry_at)),
	};
	if let Some(at) = next {
		host.arm_timer(at, TimerKind::ForgetPass, &EncodedKey::new(Vec::new()))?;
	}
	Ok(())
}

#[cfg(test)]
mod tests;
