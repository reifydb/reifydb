// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::WindowWith,
};
use reifydb_rql_frontend::{
	ast::ast::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue, AstWindowKind},
	diagnostic::AstError,
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::duration::Duration};

use crate::{
	duration::DurationBound,
	error::RqlError,
	plan::logical::{
		Compiler,
		operator_with::{
			Declared, declared_duration, declared_slots, entries, is_duration, is_number, literal,
			literal_boolean, reject_immutable_not_smaller_than_drop, unknown_key,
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

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_window_with(
		kind: AstWindowKind,
		with: Option<&AstOperatorWith<'bump>>,
		window: Fragment,
	) -> Result<WindowWith, ValueError> {
		let parsed = Self::parse_config(with, window)?;
		let kind = Self::build_window_kind(kind, &parsed)?;
		Self::reject_immutable_not_smaller_than_drop(&parsed)?;
		Self::reject_immutable_not_smaller_than_window(&parsed, &kind)?;
		Ok(WindowWith {
			kind,
			drop: Declared::value_of(&parsed.drop),
			immutable: Declared::value_of(&parsed.immutable),
		})
	}

	fn parse_config(with: Option<&AstOperatorWith<'bump>>, window: Fragment) -> Result<ParsedConfig, ValueError> {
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
		entry: &AstOperatorWithEntry<'bump>,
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
								fragment: token.fragment.to_owned(),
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
		entry: &AstOperatorWithEntry<'bump>,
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

	fn reject_immutable_not_smaller_than_drop(parsed: &ParsedConfig) -> Result<(), ValueError> {
		reject_immutable_not_smaller_than_drop(parsed.immutable.as_ref(), parsed.drop.as_ref())
	}

	fn window_base_span(kind: &WindowKind) -> Option<Duration> {
		match kind {
			WindowKind::Session {
				gap,
			} => Some(*gap),
			WindowKind::Tumbling {
				size,
			}
			| WindowKind::Sliding {
				size,
				..
			}
			| WindowKind::Rolling {
				size,
				..
			} => match size {
				WindowSize::Duration(duration) => Some(*duration),
				WindowSize::Slots(_) => None,
			},
		}
	}

	pub(crate) fn reject_immutable_not_smaller_than_window(
		parsed: &ParsedConfig,
		kind: &WindowKind,
	) -> Result<(), ValueError> {
		let Some(immutable) = parsed.immutable.as_ref() else {
			return Ok(());
		};
		let Some(window_span) = Self::window_base_span(kind) else {
			return Ok(());
		};
		if immutable.value < window_span {
			return Ok(());
		}
		let window_value = match kind {
			WindowKind::Session {
				..
			} => Self::declared_text(parsed.gap.as_ref().map(|declared| &declared.fragment)),
			_ => Self::declared_text(parsed.duration.as_ref().map(|declared| &declared.fragment)),
		};
		Err(RqlError::WindowImmutableNotSmallerThanWindow {
			immutable_value: immutable.fragment.text().to_string(),
			window_value,
			fragment: immutable.fragment.clone(),
		}
		.into())
	}

	fn reject_pane_not_fitting(parsed: &ParsedConfig, window: Duration) -> Result<(), ValueError> {
		let window_value = Self::declared_text(parsed.duration.as_ref().map(|declared| &declared.fragment));
		let Some(pane) = parsed.pane.as_ref() else {
			return Err(RqlError::WindowPaneRequired {
				fragment: parsed
					.duration
					.as_ref()
					.map(|declared| declared.fragment.clone())
					.unwrap_or_else(|| parsed.window.clone()),
				window_value,
			}
			.into());
		};
		let pane_nanos = pane.value.as_nanos()?;
		let window_nanos = window.as_nanos()?;
		if pane_nanos > window_nanos {
			return Err(RqlError::WindowPaneLargerThanWindow {
				fragment: pane.fragment.clone(),
				pane_value: pane.fragment.text().to_string(),
				window_value,
			}
			.into());
		}
		if window_nanos % pane_nanos != 0 {
			return Err(RqlError::WindowPaneNotDividingWindow {
				fragment: pane.fragment.clone(),
				pane_value: pane.fragment.text().to_string(),
				window_value,
			}
			.into());
		}
		Ok(())
	}

	fn declared_slide(parsed: &ParsedConfig) -> Option<Fragment> {
		parsed.slide_duration
			.as_ref()
			.map(|declared| declared.fragment.clone())
			.or_else(|| parsed.slide_slots.as_ref().map(|declared| declared.fragment.clone()))
	}

	fn declared_size(parsed: &ParsedConfig) -> Option<Fragment> {
		parsed.duration
			.as_ref()
			.map(|declared| declared.fragment.clone())
			.or_else(|| parsed.slots.as_ref().map(|declared| declared.fragment.clone()))
	}

	fn declared_text(fragment: Option<&Fragment>) -> String {
		fragment.map(|fragment| fragment.text().to_string()).unwrap_or_default()
	}

	fn reject_slide_in_a_different_domain(
		parsed: &ParsedConfig,
		size: &WindowSize,
		slide: &WindowSize,
	) -> Result<(), ValueError> {
		let domain = |measure: &WindowSize| match measure {
			WindowSize::Duration(_) => "duration",
			WindowSize::Slots(_) => "count",
		};
		if domain(size) == domain(slide) {
			return Ok(());
		}
		let slide_declared = Self::declared_slide(parsed);
		Err(RqlError::WindowIncompatibleSlideType {
			window_type: domain(size).to_string(),
			slide_type: domain(slide).to_string(),
			fragment: slide_declared.unwrap_or_else(|| parsed.window.clone()),
		}
		.into())
	}

	fn reject_slide_of_zero(parsed: &ParsedConfig, slide: &WindowSize) -> Result<(), ValueError> {
		let zero = match slide {
			WindowSize::Duration(slide) => slide.is_zero(),
			WindowSize::Slots(slide) => *slide == 0,
		};
		if !zero {
			return Ok(());
		}
		let slide_declared = Self::declared_slide(parsed);
		Err(RqlError::WindowSlideNotPositive {
			window_value: Self::declared_text(Self::declared_size(parsed).as_ref()),
			fragment: slide_declared.unwrap_or_else(|| parsed.window.clone()),
		}
		.into())
	}

	fn reject_slide_not_smaller_than_size(
		parsed: &ParsedConfig,
		size: &WindowSize,
		slide: &WindowSize,
	) -> Result<(), ValueError> {
		let too_large = match (size, slide) {
			(WindowSize::Duration(size), WindowSize::Duration(slide)) => slide >= size,
			(WindowSize::Slots(size), WindowSize::Slots(slide)) => slide >= size,
			_ => false,
		};
		if !too_large {
			return Ok(());
		}
		let slide_declared = Self::declared_slide(parsed);
		Err(RqlError::WindowSlideTooLarge {
			slide_value: Self::declared_text(slide_declared.as_ref()),
			window_value: Self::declared_text(Self::declared_size(parsed).as_ref()),
			fragment: slide_declared.unwrap_or_else(|| parsed.window.clone()),
		}
		.into())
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
