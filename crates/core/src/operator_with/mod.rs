// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::value::{decode_params, encode_params};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, duration::Duration},
};
use serde::{Deserialize, Serialize};

use crate::{
	common::{OnEmpty, WindowKind, WindowSize},
	error::CoreError,
	internal_error,
	row::{JoinPick, JoinSpans},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WithSpan {
	Duration(Duration),
	Slots(u64),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowWith {
	pub kind: WindowKind,
	pub drop: Option<Duration>,
	pub immutable: Option<Duration>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Emit {
	#[default]
	On,
	Off,
	After(Duration),
}

impl From<bool> for Emit {
	fn from(on: bool) -> Self {
		match on {
			true => Emit::On,
			false => Emit::Off,
		}
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum InsertTo {
	#[default]
	Insert,
	Drop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateTo {
	#[default]
	Update,
	Insert,
	Drop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeleteTo {
	#[default]
	Delete,
	Insert,
	Drop,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangesWith {
	pub insert: InsertTo,
	pub update: UpdateTo,
	pub update_on: Vec<String>,
	pub delete: DeleteTo,
}

impl ChangesWith {
	pub fn renumbers_inserts(&self) -> bool {
		self.update == UpdateTo::Insert || (self.update == UpdateTo::Drop && self.delete == DeleteTo::Insert)
	}
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JoinWith {
	pub drop: Option<JoinSpans>,
	pub forget: Option<JoinSpans>,
	pub emit: Emit,
	pub pick: Option<JoinPick>,
	pub exact: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupWith {
	pub drop: Option<Duration>,
	pub forget: Option<Duration>,
	pub emit: Emit,
	pub exact: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyWith {
	pub window: Option<WindowKind>,
	pub drop: Option<WithSpan>,
	pub immutable: Option<WithSpan>,
	pub forget: Option<Duration>,
}

fn check_forget_not_below_drop(forget: Option<Duration>, drop_span: Option<Duration>) -> Result<(), ValueError> {
	let (Some(forget), Some(drop_span)) = (forget, drop_span) else {
		return Ok(());
	};
	if forget < drop_span {
		return Err(CoreError::OperatorWithForgetBelowDrop {
			forget,
			drop: drop_span,
		}
		.into());
	}
	Ok(())
}

impl JoinWith {
	pub fn forget_left(&self) -> Option<Duration> {
		self.forget.as_ref().and_then(|spans| spans.left)
	}

	pub fn forget_right(&self) -> Option<Duration> {
		self.forget.as_ref().and_then(|spans| spans.right)
	}

	pub fn effective_drop_left(&self) -> Option<Duration> {
		self.drop.as_ref().and_then(|spans| spans.left).or(self.forget_left())
	}

	pub fn effective_drop_right(&self) -> Option<Duration> {
		self.drop.as_ref().and_then(|spans| spans.right).or(self.forget_right())
	}

	pub fn check_forget(&self) -> Result<(), ValueError> {
		check_forget_not_below_drop(self.forget_left(), self.drop.as_ref().and_then(|spans| spans.left))?;
		check_forget_not_below_drop(self.forget_right(), self.drop.as_ref().and_then(|spans| spans.right))
	}
}

impl LookupWith {
	pub fn effective_drop(&self) -> Option<Duration> {
		self.drop.or(self.forget)
	}

	pub fn check_forget(&self) -> Result<(), ValueError> {
		check_forget_not_below_drop(self.forget, self.drop)
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AggregateWith {}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistinctWith {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowKnobs {
	pub drop: Option<Duration>,
	pub immutable: Option<Duration>,
}

impl WindowKnobs {
	pub fn from_operator_with(with: &ApplyWith) -> Result<Self, ValueError> {
		let knobs = Self {
			drop: duration_span("drop", with.drop)?,
			immutable: duration_span("immutable", with.immutable)?,
		};
		if let (Some(drop_span), Some(immutable)) = (knobs.drop, knobs.immutable)
			&& immutable >= drop_span
		{
			return Err(CoreError::OperatorWithImmutableNotBelowDrop {
				immutable,
				drop: drop_span,
			}
			.into());
		}
		Ok(knobs)
	}
}

impl ApplyWith {
	pub fn window_duration(&self) -> Result<Duration, ValueError> {
		let Some(kind) = &self.window else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		match kind.size() {
			None => Err(CoreError::OperatorWithWindowKindUnsupported {
				kind: kind.name(),
				supported: "tumbling, sliding or rolling".to_string(),
			}
			.into()),
			Some(WindowSize::Duration(d)) => Ok(*d),
			Some(WindowSize::Slots(count)) => Err(CoreError::OperatorWithWindowSizeSlots {
				count: *count,
			}
			.into()),
		}
	}

	pub fn window_slots(&self) -> Result<u64, ValueError> {
		let Some(kind) = &self.window else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		match kind.size() {
			None => Err(CoreError::OperatorWithWindowKindUnsupported {
				kind: kind.name(),
				supported: "tumbling, sliding or rolling".to_string(),
			}
			.into()),
			Some(WindowSize::Slots(n)) => Ok(*n),
			Some(WindowSize::Duration(d)) => Err(CoreError::OperatorWithWindowSizeDuration {
				size: *d,
			}
			.into()),
		}
	}

	pub fn window_slide_duration(&self) -> Result<Option<Duration>, ValueError> {
		match &self.window {
			Some(WindowKind::Sliding {
				slide,
				..
			}) => match slide {
				WindowSize::Duration(d) => Ok(Some(*d)),
				WindowSize::Slots(count) => Err(CoreError::OperatorWithWindowSlideSlots {
					count: *count,
				}
				.into()),
			},
			_ => Ok(None),
		}
	}

	pub fn window_slide_slots(&self) -> Result<Option<u64>, ValueError> {
		match &self.window {
			Some(WindowKind::Sliding {
				slide,
				..
			}) => match slide {
				WindowSize::Slots(n) => Ok(Some(*n)),
				WindowSize::Duration(d) => Err(CoreError::OperatorWithWindowSlideDuration {
					slide: *d,
				}
				.into()),
			},
			_ => Ok(None),
		}
	}

	pub fn window_session_gap(&self) -> Option<Duration> {
		match &self.window {
			Some(WindowKind::Session {
				gap,
			}) => Some(*gap),
			_ => None,
		}
	}

	pub fn check_session_window(&self) -> Result<(), ValueError> {
		let Some(gap) = self.window_session_gap() else {
			return Ok(());
		};
		if !gap.is_positive() {
			return Err(CoreError::OperatorWithSessionZeroGap.into());
		}
		self.drop_duration()?;
		match duration_span("immutable", self.immutable)? {
			Some(immutable) if immutable.is_positive() => Err(CoreError::OperatorWithSessionImmutable {
				immutable,
			}
			.into()),
			_ => Ok(()),
		}
	}

	pub fn effective_drop(&self) -> Result<Option<Duration>, ValueError> {
		match self.drop_duration()? {
			Some(drop_span) => Ok(Some(drop_span)),
			None => Ok(self.forget),
		}
	}

	pub fn check_forget(&self) -> Result<(), ValueError> {
		check_forget_not_below_drop(self.forget, self.drop_duration()?)
	}

	pub fn reject_forget(&self) -> Result<(), ValueError> {
		match self.forget {
			None => Ok(()),
			Some(_) => Err(CoreError::OperatorWithForgetNotSupported.into()),
		}
	}
	pub fn reject_window(&self) -> Result<(), ValueError> {
		match &self.window {
			None => Ok(()),
			Some(kind) => Err(CoreError::OperatorWithWindowNotSupported {
				kind: kind.name(),
			}
			.into()),
		}
	}

	pub fn require_window(&self, supported: &'static str) -> Result<&WindowKind, ValueError> {
		let Some(kind) = &self.window else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		if kind.name() != supported {
			return Err(CoreError::OperatorWithWindowKindUnsupported {
				kind: kind.name(),
				supported: supported.to_string(),
			}
			.into());
		}
		Ok(kind)
	}

	pub fn drop_duration(&self) -> Result<Option<Duration>, ValueError> {
		match self.drop {
			None => Ok(None),
			Some(WithSpan::Duration(d)) => Ok(Some(d)),
			Some(WithSpan::Slots(count)) => Err(CoreError::OperatorWithSlotsSpan {
				key: "drop",
				count,
			}
			.into()),
		}
	}

	pub fn drop_slots(&self) -> Result<Option<u64>, ValueError> {
		match self.drop {
			None => Ok(None),
			Some(WithSpan::Slots(n)) => Ok(Some(n)),
			Some(WithSpan::Duration(duration)) => Err(CoreError::OperatorWithDurationSpan {
				key: "drop",
				duration,
			}
			.into()),
		}
	}

	pub fn immutable_slots(&self) -> Result<Option<u64>, ValueError> {
		match self.immutable {
			None => Ok(None),
			Some(WithSpan::Slots(n)) => Ok(Some(n)),
			Some(WithSpan::Duration(duration)) => Err(CoreError::OperatorWithDurationSpan {
				key: "immutable",
				duration,
			}
			.into()),
		}
	}
}

pub fn encode_apply_with(with: &ApplyWith) -> Result<Vec<u8>, ValueError> {
	let mut values = HashMap::new();
	if let Some(window) = &with.window {
		values.insert("window".to_string(), Value::Utf8(window.name().to_string()));
		match window {
			WindowKind::Tumbling {
				size,
			} => insert_window_size(&mut values, size),
			WindowKind::Sliding {
				size,
				slide,
			} => {
				insert_window_size(&mut values, size);
				values.insert("slide".to_string(), window_size_value(slide));
			}
			WindowKind::Rolling {
				size,
				lag,
				pane,
				on_empty,
			} => {
				match on_empty {
					OnEmpty::Remove => {}
					OnEmpty::Carry => {
						values.insert("on_empty".to_string(), Value::Utf8("carry".to_string()));
					}
					OnEmpty::Zero => {
						return Err(internal_error!(
							"apply with cannot carry the rolling on empty zero"
						));
					}
				}
				insert_window_size(&mut values, size);
				if let Some(lag) = lag {
					values.insert("lag".to_string(), Value::Duration(*lag));
				}
				if let Some(pane) = pane {
					values.insert("pane".to_string(), Value::Duration(*pane));
				}
			}
			WindowKind::Session {
				gap,
			} => {
				values.insert("gap".to_string(), Value::Duration(*gap));
			}
		}
	}
	if let Some(drop_span) = with.drop {
		values.insert("drop".to_string(), span_value(drop_span));
	}
	if let Some(immutable) = with.immutable {
		values.insert("immutable".to_string(), span_value(immutable));
	}
	if let Some(forget) = with.forget {
		values.insert("forget".to_string(), Value::Duration(forget));
	}
	encode_params(&Params::Named(Arc::new(values)))
		.map_err(|e| internal_error!("failed to encode apply with: {}", e))
}

pub fn decode_apply_with(bytes: &[u8]) -> Result<ApplyWith, ValueError> {
	let values = match decode_params(bytes).map_err(|e| internal_error!("failed to decode apply with: {}", e))? {
		Params::None => return Ok(ApplyWith::default()),
		Params::Named(values) => values,
		Params::Ordinal(_) => return Err(internal_error!("apply with must be named params")),
	};
	let mut with = ApplyWith::default();
	let mut window_name: Option<String> = None;
	let mut duration: Option<Duration> = None;
	let mut slots: Option<u64> = None;
	let mut slide: Option<WindowSize> = None;
	let mut gap: Option<Duration> = None;
	let mut lag: Option<Duration> = None;
	let mut pane: Option<Duration> = None;
	let mut on_empty = OnEmpty::Remove;
	for (key, value) in values.iter() {
		match (key.as_str(), value) {
			("window", Value::Utf8(name)) => window_name = Some(name.clone()),
			("duration", Value::Duration(d)) => duration = Some(*d),
			("slots", Value::Uint8(n)) => slots = Some(*n),
			("slide", Value::Duration(d)) => slide = Some(WindowSize::Duration(*d)),
			("slide", Value::Uint8(n)) => slide = Some(WindowSize::Slots(*n)),
			("gap", Value::Duration(d)) => gap = Some(*d),
			("lag", Value::Duration(d)) => lag = Some(*d),
			("pane", Value::Duration(d)) => pane = Some(*d),
			("on_empty", Value::Utf8(action)) if action == "carry" => on_empty = OnEmpty::Carry,
			("drop", value) => with.drop = Some(value_span(key, value)?),
			("immutable", value) => with.immutable = Some(value_span(key, value)?),
			("forget", Value::Duration(forget)) => with.forget = Some(*forget),
			_ => return Err(internal_error!("unexpected apply with entry {}: {:?}", key, value)),
		}
	}
	with.window = decode_window_kind(window_name, duration, slots, slide, gap, lag, pane, on_empty)?;
	Ok(with)
}

#[allow(clippy::too_many_arguments)]
fn decode_window_kind(
	window_name: Option<String>,
	duration: Option<Duration>,
	slots: Option<u64>,
	slide: Option<WindowSize>,
	gap: Option<Duration>,
	lag: Option<Duration>,
	pane: Option<Duration>,
	on_empty: OnEmpty,
) -> Result<Option<WindowKind>, ValueError> {
	let Some(window_name) = window_name else {
		if duration.is_some()
			|| slots.is_some() || slide.is_some()
			|| gap.is_some() || lag.is_some()
			|| pane.is_some()
		{
			return Err(internal_error!("apply with has a window size key without 'window'"));
		}
		if on_empty != OnEmpty::Remove {
			return Err(internal_error!("apply with has 'on_empty' without 'window'"));
		}
		return Ok(None);
	};
	if on_empty != OnEmpty::Remove && window_name != "rolling" {
		return Err(internal_error!("apply with has 'on_empty' on a {} window", window_name));
	}
	match window_name.as_str() {
		"tumbling" => {
			if slide.is_some() || gap.is_some() || lag.is_some() || pane.is_some() {
				return Err(internal_error!("apply with has a key the tumbling window does not use"));
			}
			Ok(Some(WindowKind::Tumbling {
				size: decode_window_size(duration, slots)?,
			}))
		}
		"sliding" => {
			let size = decode_window_size(duration, slots)?;
			let Some(slide) = slide else {
				return Err(internal_error!("apply with is missing 'slide' for a sliding window"));
			};
			if gap.is_some() || lag.is_some() || pane.is_some() {
				return Err(internal_error!("apply with has a key the sliding window does not use"));
			}
			Ok(Some(WindowKind::Sliding {
				size,
				slide,
			}))
		}
		"rolling" => {
			let size = decode_window_size(duration, slots)?;
			if slide.is_some() || gap.is_some() {
				return Err(internal_error!("apply with has a key the rolling window does not use"));
			}
			Ok(Some(WindowKind::Rolling {
				size,
				lag,
				pane,
				on_empty,
			}))
		}
		"session" => {
			let Some(gap) = gap else {
				return Err(internal_error!("apply with is missing 'gap' for a session window"));
			};
			if duration.is_some() || slots.is_some() || slide.is_some() || lag.is_some() || pane.is_some() {
				return Err(internal_error!("apply with has a key the session window does not use"));
			}
			Ok(Some(WindowKind::Session {
				gap,
			}))
		}
		other => Err(internal_error!("apply with has an unknown window kind {}", other)),
	}
}

fn decode_window_size(duration: Option<Duration>, slots: Option<u64>) -> Result<WindowSize, ValueError> {
	match (duration, slots) {
		(Some(d), None) => Ok(WindowSize::Duration(d)),
		(None, Some(n)) => Ok(WindowSize::Slots(n)),
		(None, None) => Err(internal_error!("apply with is missing 'duration' or 'slots' for its window")),
		(Some(_), Some(_)) => Err(internal_error!("apply with has both 'duration' and 'slots'")),
	}
}

fn insert_window_size(values: &mut HashMap<String, Value>, size: &WindowSize) {
	match size {
		WindowSize::Duration(d) => {
			values.insert("duration".to_string(), Value::Duration(*d));
		}
		WindowSize::Slots(n) => {
			values.insert("slots".to_string(), Value::Uint8(*n));
		}
	}
}

fn window_size_value(size: &WindowSize) -> Value {
	match size {
		WindowSize::Duration(d) => Value::Duration(*d),
		WindowSize::Slots(n) => Value::Uint8(*n),
	}
}

fn span_value(span: WithSpan) -> Value {
	match span {
		WithSpan::Duration(duration) => Value::Duration(duration),
		WithSpan::Slots(count) => Value::Uint8(count),
	}
}

fn value_span(key: &str, value: &Value) -> Result<WithSpan, ValueError> {
	match value {
		Value::Duration(duration) => Ok(WithSpan::Duration(*duration)),
		Value::Uint8(count) => Ok(WithSpan::Slots(*count)),
		_ => Err(internal_error!("unexpected apply with entry {}: {:?}", key, value)),
	}
}

fn duration_span(key: &'static str, span: Option<WithSpan>) -> Result<Option<Duration>, ValueError> {
	match span {
		None => Ok(None),
		Some(WithSpan::Duration(duration)) => Ok(Some(duration)),
		Some(WithSpan::Slots(count)) => Err(CoreError::OperatorWithSlotsSpan {
			key,
			count,
		}
		.into()),
	}
}

#[cfg(test)]
mod tests;
