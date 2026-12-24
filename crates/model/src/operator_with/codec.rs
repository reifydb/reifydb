// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::value::{decode_params, encode_params};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::catalog::flow::OperatorId,
	internal_error,
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
};

pub fn encode_apply_with(with: &ApplyWith) -> Result<Vec<u8>, ValueError> {
	let mut values = HashMap::new();
	match &with.windows {
		Windows::NoWindow {
			immutable,
		} => insert_immutable(&mut values, *immutable),
		Windows::Single(window, immutable) => {
			values.extend(window_entries(window)?);
			insert_immutable(&mut values, *immutable);
		}
		Windows::Members(members) => {
			let records = members.iter().map(member_value).collect::<Result<Vec<_>, ValueError>>()?;
			values.insert("members".to_string(), Value::list(records, TypeSpec::bare(ValueType::Any)));
		}
	}
	if let Some(drop_span) = with.drop {
		values.insert("drop".to_string(), span_value(drop_span));
	}
	if let Some(forget) = with.forget {
		values.insert("forget".to_string(), Value::Duration(forget));
	}
	encode_params(&Params::Named(Arc::new(values)))
		.map_err(|e| internal_error!("failed to encode apply with: {}", e))
}

fn insert_immutable(values: &mut HashMap<String, Value>, immutable: Option<WithSpan>) {
	if let Some(immutable) = immutable {
		values.insert("immutable".to_string(), span_value(immutable));
	}
}

fn member_value(member: &MemberWith) -> Result<Value, ValueError> {
	let mut fields = vec![("state".to_string(), Value::Uint64(member.state.0))];
	fields.extend(window_entries(&member.window)?);
	if let Some(immutable) = member.immutable {
		fields.push(("immutable".to_string(), span_value(immutable)));
	}
	let types = fields.iter().map(|(key, value)| (key.clone(), TypeSpec::bare(value.get_type()))).collect();
	Ok(Value::record(fields, types))
}

fn window_entries(window: &WindowKind) -> Result<Vec<(String, Value)>, ValueError> {
	let mut entries = vec![("window".to_string(), Value::Utf8(window.name().to_string()))];
	match window {
		WindowKind::Tumbling {
			size,
		} => entries.push(window_size_entry(size)),
		WindowKind::Sliding {
			size,
			slide,
		} => {
			entries.push(window_size_entry(size));
			entries.push(("slide".to_string(), window_size_value(slide)));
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
					entries.push(("on_empty".to_string(), Value::Utf8("carry".to_string())));
				}
				OnEmpty::Zero => {
					return Err(internal_error!(
						"apply with cannot carry the rolling on empty zero"
					));
				}
			}
			entries.push(window_size_entry(size));
			if let Some(lag) = lag {
				entries.push(("lag".to_string(), Value::Duration(*lag)));
			}
			if let Some(pane) = pane {
				entries.push(("pane".to_string(), Value::Duration(*pane)));
			}
		}
		WindowKind::Session {
			gap,
		} => {
			entries.push(("gap".to_string(), Value::Duration(*gap)));
		}
	}
	Ok(entries)
}

pub fn decode_apply_with(bytes: &[u8]) -> Result<ApplyWith, ValueError> {
	let values = match decode_params(bytes).map_err(|e| internal_error!("failed to decode apply with: {}", e))? {
		Params::None => return Ok(ApplyWith::default()),
		Params::Named(values) => values,
		Params::Ordinal(_) => return Err(internal_error!("apply with must be named params")),
	};
	let mut with = ApplyWith::default();
	let mut keys = WindowKeys::default();
	let mut immutable: Option<WithSpan> = None;
	let mut members: Option<Vec<MemberWith>> = None;
	for (key, value) in values.iter() {
		if keys.read(key, value) {
			continue;
		}
		match (key.as_str(), value) {
			("drop", value) => with.drop = Some(value_span(key, value)?),
			("immutable", value) => immutable = Some(value_span(key, value)?),
			("forget", Value::Duration(forget)) => with.forget = Some(*forget),
			("members", Value::List(records, _)) => {
				members = Some(records
					.iter()
					.map(decode_member)
					.collect::<Result<Vec<_>, ValueError>>()?)
			}
			_ => return Err(internal_error!("unexpected apply with entry {}: {:?}", key, value)),
		}
	}
	with.windows = match members {
		Some(members) => {
			if keys != WindowKeys::default() || immutable.is_some() {
				return Err(internal_error!("apply with has window keys next to 'members'"));
			}
			Windows::Members(members)
		}
		None => match keys.window_kind()? {
			Some(kind) => Windows::Single(kind, immutable),
			None => Windows::NoWindow {
				immutable,
			},
		},
	};
	Ok(with)
}

fn decode_member(record: &Value) -> Result<MemberWith, ValueError> {
	let Value::Record(fields, _) = record else {
		return Err(internal_error!("apply with member must be a record: {:?}", record));
	};
	let mut keys = WindowKeys::default();
	let mut state: Option<OperatorId> = None;
	let mut immutable: Option<WithSpan> = None;
	for (key, value) in fields {
		if keys.read(key, value) {
			continue;
		}
		match (key.as_str(), value) {
			("state", Value::Uint64(id)) => state = Some(OperatorId(*id)),
			("immutable", value) => immutable = Some(value_span(key, value)?),
			_ => return Err(internal_error!("unexpected apply with member entry {}: {:?}", key, value)),
		}
	}
	let Some(state) = state else {
		return Err(internal_error!("apply with member is missing 'state'"));
	};
	let Some(window) = keys.window_kind()? else {
		return Err(internal_error!("apply with member is missing 'window'"));
	};
	Ok(MemberWith {
		state,
		window,
		immutable,
	})
}

#[derive(Default, PartialEq)]
struct WindowKeys {
	window_name: Option<String>,
	duration: Option<Duration>,
	slots: Option<u64>,
	slide: Option<WindowSize>,
	gap: Option<Duration>,
	lag: Option<Duration>,
	pane: Option<Duration>,
	on_empty: OnEmpty,
}

impl WindowKeys {
	fn read(&mut self, key: &str, value: &Value) -> bool {
		match (key, value) {
			("window", Value::Utf8(name)) => self.window_name = Some(name.clone()),
			("duration", Value::Duration(d)) => self.duration = Some(*d),
			("slots", Value::Uint64(n)) => self.slots = Some(*n),
			("slide", Value::Duration(d)) => self.slide = Some(WindowSize::Duration(*d)),
			("slide", Value::Uint64(n)) => self.slide = Some(WindowSize::Slots(*n)),
			("gap", Value::Duration(d)) => self.gap = Some(*d),
			("lag", Value::Duration(d)) => self.lag = Some(*d),
			("pane", Value::Duration(d)) => self.pane = Some(*d),
			("on_empty", Value::Utf8(action)) if action == "carry" => self.on_empty = OnEmpty::Carry,
			_ => return false,
		}
		true
	}

	fn window_kind(self) -> Result<Option<WindowKind>, ValueError> {
		decode_window_kind(
			self.window_name,
			self.duration,
			self.slots,
			self.slide,
			self.gap,
			self.lag,
			self.pane,
			self.on_empty,
		)
	}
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

fn window_size_entry(size: &WindowSize) -> (String, Value) {
	match size {
		WindowSize::Duration(d) => ("duration".to_string(), Value::Duration(*d)),
		WindowSize::Slots(n) => ("slots".to_string(), Value::Uint64(*n)),
	}
}

fn window_size_value(size: &WindowSize) -> Value {
	match size {
		WindowSize::Duration(d) => Value::Duration(*d),
		WindowSize::Slots(n) => Value::Uint64(*n),
	}
}

fn span_value(span: WithSpan) -> Value {
	match span {
		WithSpan::Duration(duration) => Value::Duration(duration),
		WithSpan::Slots(count) => Value::Uint64(count),
	}
}

fn value_span(key: &str, value: &Value) -> Result<WithSpan, ValueError> {
	match value {
		Value::Duration(duration) => Ok(WithSpan::Duration(*duration)),
		Value::Uint64(count) => Ok(WithSpan::Slots(*count)),
		_ => Err(internal_error!("unexpected apply with entry {}: {:?}", key, value)),
	}
}
