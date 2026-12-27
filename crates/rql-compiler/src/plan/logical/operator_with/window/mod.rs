// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod validate;

use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::{WindowWith, Windows, WithSpan},
};
use reifydb_rql_syntax::{
	ast::ast::query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue, AstWindowKind},
	diagnostic::AstError,
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::duration::Duration};

use crate::{
	duration::DurationBound,
	plan::logical::{
		Compiler,
		operator_with::{
			Declared, declared_duration, declared_slots, entries, is_duration, is_number, literal,
			literal_boolean, unknown_key,
		},
	},
};

const NATIVE_ON_EMPTY: &[(&str, OnEmpty)] = &[("zero", OnEmpty::Zero), ("remove", OnEmpty::Remove)];

const WINDOW_CONFIG_KEYS: &str = "duration, slide, gap, lag, pane, drop, immutable, or on";

#[derive(Debug, Default)]
pub(crate) struct ParsedConfig {
	pub duration: Option<Declared<Duration>>,
	pub slots: Option<Declared<u64>>,
	pub slide_duration: Option<Declared<Duration>>,
	pub slide_slots: Option<Declared<u64>>,
	pub gap: Option<Declared<Duration>>,
	pub lag: Option<Declared<Duration>>,
	pub pane: Option<Declared<Duration>>,
	pub drop: Option<Declared<Duration>>,
	pub immutable: Option<Declared<Duration>>,
	pub on_empty: Option<Declared<OnEmpty>>,
	pub window: Fragment,
}

impl Compiler {
	pub(crate) fn compile_window_with(
		kind: AstWindowKind,
		with: Option<&AstOperatorWith>,
		window: Fragment,
	) -> Result<WindowWith, ValueError> {
		let parsed = Self::parse_config(with, window)?;
		Self::reject_span_past_nanoseconds(&parsed)?;
		let kind = Self::build_window_kind(kind, &parsed)?;
		Self::reject_immutable_not_smaller_than_drop(&parsed)?;
		Self::reject_immutable_not_smaller_than_window(&parsed, &kind)?;
		Ok(WindowWith {
			windows: Windows::Single(kind, Declared::value_of(&parsed.immutable).map(WithSpan::Duration)),
			drop: Declared::value_of(&parsed.drop),
		})
	}

	fn parse_config(with: Option<&AstOperatorWith>, window: Fragment) -> Result<ParsedConfig, ValueError> {
		let mut parsed = ParsedConfig {
			window,
			..Default::default()
		};
		for entry in entries(with) {
			match entry.key.word() {
				Some("on") => parsed.on_empty = Some(Self::parse_on(entry, NATIVE_ON_EMPTY)?),
				_ => Self::parse_config_item(entry, &mut parsed)?,
			}
		}
		if let Some(slide) = parsed.slide_slots.as_ref() {
			return Err(AstError::UnexpectedToken {
				expected: "duration literal".to_string(),
				fragment: slide.fragment.clone(),
			}
			.into());
		}
		Ok(parsed)
	}

	pub(crate) fn parse_on(
		entry: &AstOperatorWithEntry,
		actions: &[(&str, OnEmpty)],
	) -> Result<Declared<OnEmpty>, ValueError> {
		let names: Vec<&str> = actions.iter().map(|(name, _)| *name).collect();
		let expected_action = format!("the empty action {}", names.join(" or "));
		let example = names.first().copied().unwrap_or("remove");
		let Some(AstOperatorWithValue::Block(conditions)) = &entry.value else {
			return Err(AstError::UnexpectedToken {
				expected: format!("a block of conditions such as {{ empty: {example} }}"),
				fragment: entry.key.fragment(),
			}
			.into());
		};
		let mut on_empty = None;
		for condition in conditions {
			if condition.key.word() != Some("empty") {
				return Err(unknown_key(condition, "the condition empty"));
			}
			let action = match &condition.value {
				Some(AstOperatorWithValue::Word(token)) => {
					match actions.iter().find(|(name, _)| *name == token.fragment.text()) {
						Some((_, action)) => *action,
						None => {
							return Err(AstError::UnexpectedToken {
								expected: expected_action,
								fragment: token.fragment.clone(),
							}
							.into());
						}
					}
				}
				Some(AstOperatorWithValue::Literal(token)) => {
					return Err(AstError::UnexpectedToken {
						expected: expected_action,
						fragment: token.fragment.to_owned(),
					}
					.into());
				}
				Some(AstOperatorWithValue::Block(_)) | None => {
					return Err(AstError::UnexpectedToken {
						expected: expected_action,
						fragment: condition.key.fragment(),
					}
					.into());
				}
			};
			on_empty = Some(Declared {
				value: action,
				fragment: condition.key.fragment(),
			});
		}
		on_empty.ok_or_else(|| {
			AstError::UnexpectedToken {
				expected: format!("at least one condition such as {{ empty: {example} }}"),
				fragment: entry.key.fragment(),
			}
			.into()
		})
	}

	pub(crate) fn parse_config_item(
		entry: &AstOperatorWithEntry,
		config: &mut ParsedConfig,
	) -> Result<(), ValueError> {
		let Some(key) = entry.key.word() else {
			return Err(unknown_key(entry, WINDOW_CONFIG_KEYS));
		};
		match key {
			"duration" => {
				config.duration = Some(declared_duration(
					literal(entry)?,
					"'duration'",
					DurationBound::Positive,
				)?);
			}
			"slide" => {
				let token = literal(entry)?;
				if is_duration(token) {
					config.slide_duration =
						Some(declared_duration(token, "'slide'", DurationBound::Positive)?);
				} else if is_number(token) {
					config.slide_slots = Some(declared_slots(token)?);
				} else {
					return Err(AstError::UnexpectedToken {
						expected: "duration literal or number".to_string(),
						fragment: token.fragment.to_owned(),
					}
					.into());
				}
			}
			"gap" => {
				config.gap =
					Some(declared_duration(literal(entry)?, "'gap'", DurationBound::AllowZero)?);
			}
			"lag" => {
				config.lag =
					Some(declared_duration(literal(entry)?, "'lag'", DurationBound::AllowZero)?);
			}
			"pane" => {
				config.pane =
					Some(declared_duration(literal(entry)?, "'pane'", DurationBound::Positive)?);
			}
			"drop" => {
				config.drop =
					Some(declared_duration(literal(entry)?, "'drop'", DurationBound::AllowZero)?);
			}
			"immutable" => {
				let token = literal(entry)?;
				match literal_boolean(token) {
					Some(true) => {
						config.immutable = Some(Declared {
							value: Duration::zero(),
							fragment: token.fragment.to_owned(),
						});
					}
					Some(false) => {}
					None => {
						config.immutable = Some(declared_duration(
							token,
							"'immutable'",
							DurationBound::AllowZero,
						)?);
					}
				}
			}
			_ => return Err(unknown_key(entry, WINDOW_CONFIG_KEYS)),
		}
		Ok(())
	}

	#[inline]
	pub(crate) fn build_window_kind(kind: AstWindowKind, parsed: &ParsedConfig) -> Result<WindowKind, ValueError> {
		if let Some(lag) = parsed.lag.as_ref()
			&& !matches!(kind, AstWindowKind::Rolling)
		{
			return Err(AstError::UnexpectedToken {
				expected: "lag is only supported for rolling windows".to_string(),
				fragment: lag.fragment.clone(),
			}
			.into());
		}

		if let Some(slide) = parsed
			.slide_duration
			.as_ref()
			.map(|d| &d.fragment)
			.or_else(|| parsed.slide_slots.as_ref().map(|c| &c.fragment))
			&& !matches!(kind, AstWindowKind::Sliding)
		{
			return Err(AstError::UnexpectedToken {
				expected: "slide is only supported for sliding windows".to_string(),
				fragment: slide.clone(),
			}
			.into());
		}

		if let Some(pane) = parsed.pane.as_ref()
			&& !matches!(kind, AstWindowKind::Rolling)
		{
			return Err(AstError::UnexpectedToken {
				expected: "pane is only supported for rolling windows".to_string(),
				fragment: pane.fragment.clone(),
			}
			.into());
		}

		if let Some(on_empty) = parsed.on_empty.as_ref()
			&& !matches!(kind, AstWindowKind::Rolling)
		{
			return Err(AstError::UnexpectedToken {
				expected: "on is only supported for rolling windows".to_string(),
				fragment: on_empty.fragment.clone(),
			}
			.into());
		}

		if let Some(gap) = parsed.gap.as_ref()
			&& !matches!(kind, AstWindowKind::Session)
		{
			return Err(AstError::UnexpectedToken {
				expected: "gap is only supported for session windows".to_string(),
				fragment: gap.fragment.clone(),
			}
			.into());
		}

		match kind {
			AstWindowKind::Tumbling => {
				let size = Self::build_measure(parsed)?;
				Ok(WindowKind::Tumbling {
					size,
				})
			}
			AstWindowKind::Sliding => {
				let size = Self::build_measure(parsed)?;
				let slide = if let Some(d) = parsed.slide_duration.as_ref() {
					WindowSize::Duration(d.value)
				} else if let Some(c) = parsed.slide_slots.as_ref() {
					WindowSize::Slots(c.value)
				} else {
					return Err(AstError::UnexpectedToken {
						expected: "slide parameter is required for sliding windows".to_string(),
						fragment: parsed.window.clone(),
					}
					.into());
				};
				Self::reject_slide_in_a_different_domain(parsed, &size, &slide)?;
				Self::reject_slide_of_zero(parsed, &slide)?;
				Self::reject_slide_not_smaller_than_size(parsed, &size, &slide)?;
				Self::reject_too_many_windows(parsed, &size, &slide)?;
				Ok(WindowKind::Sliding {
					size,
					slide,
				})
			}
			AstWindowKind::Rolling => {
				let size = Self::build_measure(parsed)?;
				if let Some(lag) = parsed.lag.as_ref()
					&& !matches!(size, WindowSize::Duration(_))
				{
					return Err(AstError::UnexpectedToken {
						expected: "lag is only supported with a duration size".to_string(),
						fragment: lag.fragment.clone(),
					}
					.into());
				}
				if let Some(pane) = parsed.pane.as_ref()
					&& !matches!(size, WindowSize::Duration(_))
				{
					return Err(AstError::UnexpectedToken {
						expected: "pane is only supported with a duration size".to_string(),
						fragment: pane.fragment.clone(),
					}
					.into());
				}
				if let WindowSize::Duration(window) = size {
					Self::reject_pane_not_fitting(parsed, window)?;
				}
				Ok(WindowKind::Rolling {
					size,
					lag: Declared::value_of(&parsed.lag),
					pane: Declared::value_of(&parsed.pane),
					on_empty: Declared::value_of(&parsed.on_empty).unwrap_or_default(),
				})
			}
			AstWindowKind::Session => {
				let gap = parsed.gap.as_ref().ok_or_else(|| AstError::UnexpectedToken {
					expected: "gap parameter is required for session windows".to_string(),
					fragment: parsed.window.clone(),
				})?;
				Ok(WindowKind::Session {
					gap: gap.value,
				})
			}
		}
	}

	fn build_measure(parsed: &ParsedConfig) -> Result<WindowSize, ValueError> {
		if parsed.duration.is_some()
			&& let Some(slots) = parsed.slots.as_ref()
		{
			return Err(AstError::UnexpectedToken {
				expected: "duration and slots cannot both be specified".to_string(),
				fragment: slots.fragment.clone(),
			}
			.into());
		}
		if let Some(d) = parsed.duration.as_ref() {
			Ok(WindowSize::Duration(d.value))
		} else if let Some(c) = parsed.slots.as_ref() {
			Ok(WindowSize::Slots(c.value))
		} else {
			Err(AstError::UnexpectedToken {
				expected: "duration or slots must be specified".to_string(),
				fragment: parsed.window.clone(),
			}
			.into())
		}
	}
}

#[cfg(test)]
mod tests;
