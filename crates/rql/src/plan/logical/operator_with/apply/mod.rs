// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{OnEmpty, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_rql_frontend::{
	ast::ast::query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue, AstWindowKind},
	diagnostic::AstError,
	token::token::Token,
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::duration::Duration};

use crate::{
	duration::DurationBound,
	error::RqlError,
	plan::logical::{
		Compiler,
		operator_with::{
			Declared, declared_duration, declared_slots, entries, is_duration, is_number, literal,
			literal_boolean, reject_immutable_not_smaller_than_drop, unknown_key, window::ParsedConfig,
		},
	},
};

const APPLY_WITH_KEYS: &str = "window, duration, slots, slide, gap, lag, pane, drop, forget, immutable, or on";

const APPLY_ON_EMPTY: &[(&str, OnEmpty)] = &[("carry", OnEmpty::Carry), ("remove", OnEmpty::Remove)];

enum Immutable {
	Zero(Declared<()>),
	Span(Declared<WithSpan>),
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_apply_with(with: Option<&AstOperatorWith<'bump>>) -> Result<ApplyWith, ValueError> {
		let mut drop_span: Option<Declared<WithSpan>> = None;
		let mut forget: Option<Declared<Duration>> = None;
		let mut immutable: Option<Immutable> = None;
		let mut window_kind: Option<AstWindowKind> = None;
		let mut parsed = ParsedConfig::default();
		let mut size_keys_seen: Vec<(&'static str, Fragment)> = Vec::new();
		let mut immutable_key: Option<Fragment> = None;

		for entry in entries(with) {
			match entry.key.word() {
				Some("window") => {
					let (kind, fragment) = match entry.value.as_ref() {
						Some(AstOperatorWithValue::Word(token)) => {
							match token.fragment.text().to_lowercase().as_str() {
								"tumbling" => (
									AstWindowKind::Tumbling,
									token.fragment.to_owned(),
								),
								"sliding" => (
									AstWindowKind::Sliding,
									token.fragment.to_owned(),
								),
								"rolling" => (
									AstWindowKind::Rolling,
									token.fragment.to_owned(),
								),
								"session" => (
									AstWindowKind::Session,
									token.fragment.to_owned(),
								),
								_ => {
									return Err(AstError::UnexpectedToken {
										expected: "tumbling, sliding, rolling or session"
											.to_string(),
										fragment: token.fragment.to_owned(),
									}
									.into());
								}
							}
						}
						Some(AstOperatorWithValue::Literal(token)) => {
							return Err(AstError::UnexpectedToken {
								expected: "tumbling, sliding, rolling or session"
									.to_string(),
								fragment: token.fragment.to_owned(),
							}
							.into());
						}
						Some(AstOperatorWithValue::Block(_)) | None => {
							return Err(AstError::UnexpectedToken {
								expected: "tumbling, sliding, rolling or session"
									.to_string(),
								fragment: entry.key.fragment(),
							}
							.into());
						}
					};
					window_kind = Some(kind);
					parsed.window = fragment;
				}
				Some("slots") => {
					parsed.slots = Some(declared_slots(literal(entry)?)?);
					size_keys_seen.push(("slots", entry.key.fragment()));
				}
				Some("duration") => {
					Self::parse_config_item(entry, &mut parsed)?;
					size_keys_seen.push(("duration", entry.key.fragment()));
				}
				Some("slide") => {
					Self::parse_config_item(entry, &mut parsed)?;
					size_keys_seen.push(("slide", entry.key.fragment()));
				}
				Some("gap") => {
					Self::parse_config_item(entry, &mut parsed)?;
					size_keys_seen.push(("gap", entry.key.fragment()));
				}
				Some("lag") => {
					Self::parse_config_item(entry, &mut parsed)?;
					size_keys_seen.push(("lag", entry.key.fragment()));
				}
				Some("pane") => {
					parsed.pane = Some(declared_duration(
						literal(entry)?,
						"'pane'",
						DurationBound::Positive,
					)?);
					size_keys_seen.push(("pane", entry.key.fragment()));
				}
				Some("on") => {
					parsed.on_empty = Some(Self::parse_on(entry, APPLY_ON_EMPTY)?);
					size_keys_seen.push(("on", entry.key.fragment()));
				}
				Some("drop") => drop_span = Some(declared_span(literal(entry)?, "'drop'")?),
				Some("forget") => {
					forget = Some(declared_duration(
						literal(entry)?,
						"'forget'",
						DurationBound::AllowZero,
					)?)
				}
				Some("immutable") => {
					immutable_key = Some(entry.key.fragment());
					immutable = declared_immutable(entry)?;
				}
				_ => return Err(unknown_key(entry, APPLY_WITH_KEYS)),
			}
		}

		let immutable = immutable.map(|immutable| match immutable {
			Immutable::Span(span) => span,
			Immutable::Zero(zero) => Declared {
				value: if parsed.slots.is_some() {
					WithSpan::Slots(0)
				} else if parsed.duration.is_some() {
					WithSpan::Duration(Duration::zero())
				} else {
					match drop_span.as_ref().map(|drop_span| drop_span.value) {
						Some(WithSpan::Slots(_)) => WithSpan::Slots(0),
						_ => WithSpan::Duration(Duration::zero()),
					}
				},
				fragment: zero.fragment,
			},
		});

		reject_immutable_not_smaller_than_drop_in_its_unit(immutable.as_ref(), drop_span.as_ref())?;
		reject_forget_below_drop(forget.as_ref(), drop_span.as_ref())?;

		if window_kind.is_none()
			&& let Some((_, fragment)) = size_keys_seen.first()
		{
			return Err(AstError::UnexpectedToken {
				expected: "window before duration, slots, slide, gap or lag".to_string(),
				fragment: fragment.clone(),
			}
			.into());
		}

		let kind = match window_kind {
			None => None,
			Some(ast_kind) => {
				let kind_name = match ast_kind {
					AstWindowKind::Tumbling => "tumbling",
					AstWindowKind::Sliding => "sliding",
					AstWindowKind::Rolling => "rolling",
					AstWindowKind::Session => "session",
				};
				for (key_name, fragment) in &size_keys_seen {
					if !window_reads(ast_kind, key_name) {
						return Err(AstError::UnexpectedToken {
							expected: format!("a key the {} window reads", kind_name),
							fragment: fragment.clone(),
						}
						.into());
					}
				}
				if matches!(ast_kind, AstWindowKind::Rolling)
					&& let Some(fragment) = &immutable_key
				{
					return Err(AstError::UnexpectedToken {
						expected: format!("a key the {} window reads", kind_name),
						fragment: fragment.clone(),
					}
					.into());
				}

				let kind = Self::build_window_kind(ast_kind, &parsed)?;

				let size_is_slots = matches!(kind.size(), Some(WindowSize::Slots(_)));
				if let Some(drop_span) = &drop_span
					&& matches!(drop_span.value, WithSpan::Slots(_)) != size_is_slots
				{
					return Err(AstError::UnexpectedToken {
						expected: "drop in the unit of the window size".to_string(),
						fragment: drop_span.fragment.clone(),
					}
					.into());
				}
				if let Some(immutable) = &immutable
					&& matches!(immutable.value, WithSpan::Slots(_)) != size_is_slots
				{
					return Err(AstError::UnexpectedToken {
						expected: "drop in the unit of the window size".to_string(),
						fragment: immutable.fragment.clone(),
					}
					.into());
				}

				match kind.size() {
					Some(WindowSize::Slots(slots)) => {
						if let Some(immutable) = &immutable
							&& let WithSpan::Slots(immutable_slots) = immutable.value
							&& immutable_slots >= *slots
						{
							return Err(RqlError::WindowImmutableNotSmallerThanWindow {
								immutable_value: immutable.fragment.text().to_string(),
								window_value: parsed
									.slots
									.as_ref()
									.map(|declared| {
										declared.fragment.text().to_string()
									})
									.unwrap_or_default(),
								fragment: immutable.fragment.clone(),
							}
							.into());
						}
					}
					_ => {
						if let Some(immutable) = &immutable
							&& let WithSpan::Duration(duration) = immutable.value
						{
							parsed.immutable = Some(Declared {
								value: duration,
								fragment: immutable.fragment.clone(),
							});
						}
						Self::reject_immutable_not_smaller_than_window(&parsed, &kind)?;
					}
				}

				Some(kind)
			}
		};

		let immutable = Declared::value_of(&immutable);
		Ok(ApplyWith {
			windows: match kind {
				Some(kind) => Windows::Single(kind, immutable),
				None => Windows::NoWindow {
					immutable,
				},
			},
			drop: Declared::value_of(&drop_span),
			forget: Declared::value_of(&forget),
		})
	}
}

fn window_reads(kind: AstWindowKind, key: &str) -> bool {
	match kind {
		AstWindowKind::Tumbling => matches!(key, "duration" | "slots"),
		AstWindowKind::Sliding => matches!(key, "duration" | "slots" | "slide"),
		AstWindowKind::Rolling => matches!(key, "duration" | "slots" | "pane" | "lag" | "on"),
		AstWindowKind::Session => matches!(key, "gap"),
	}
}

fn declared_span(token: &Token<'_>, key: &str) -> Result<Declared<WithSpan>, ValueError> {
	if is_duration(token) {
		let declared = declared_duration(token, key, DurationBound::AllowZero)?;
		return Ok(Declared {
			value: WithSpan::Duration(declared.value),
			fragment: declared.fragment,
		});
	}
	if is_number(token) {
		let declared = declared_slots(token)?;
		return Ok(Declared {
			value: WithSpan::Slots(declared.value),
			fragment: declared.fragment,
		});
	}
	Err(AstError::UnexpectedToken {
		expected: format!("a duration such as `30s` or a row count such as `150` for {}", key),
		fragment: token.fragment.to_owned(),
	}
	.into())
}

fn declared_immutable(entry: &AstOperatorWithEntry<'_>) -> Result<Option<Immutable>, ValueError> {
	let token = literal(entry)?;
	Ok(match literal_boolean(token) {
		Some(true) => Some(Immutable::Zero(Declared {
			value: (),
			fragment: token.fragment.to_owned(),
		})),
		Some(false) => None,
		None => Some(Immutable::Span(declared_span(token, "'immutable'")?)),
	})
}

fn reject_forget_below_drop(
	forget: Option<&Declared<Duration>>,
	drop_span: Option<&Declared<WithSpan>>,
) -> Result<(), ValueError> {
	let (Some(forget), Some(drop_span)) = (forget, drop_span) else {
		return Ok(());
	};
	match drop_span.value {
		WithSpan::Duration(drop_value) if forget.value < drop_value => Err(AstError::UnexpectedToken {
			expected: "a forget of at least the drop".to_string(),
			fragment: forget.fragment.clone(),
		}
		.into()),
		_ => Ok(()),
	}
}

fn reject_immutable_not_smaller_than_drop_in_its_unit(
	immutable: Option<&Declared<WithSpan>>,
	drop_span: Option<&Declared<WithSpan>>,
) -> Result<(), ValueError> {
	let (Some(immutable), Some(drop_span)) = (immutable, drop_span) else {
		return Ok(());
	};
	match (immutable.value, drop_span.value) {
		(WithSpan::Duration(immutable_value), WithSpan::Duration(drop_value)) => {
			reject_immutable_not_smaller_than_drop(
				Some(&retag(immutable, immutable_value)),
				Some(&retag(drop_span, drop_value)),
			)
		}
		(WithSpan::Slots(immutable_value), WithSpan::Slots(drop_value)) => {
			reject_immutable_not_smaller_than_drop(
				Some(&retag(immutable, immutable_value)),
				Some(&retag(drop_span, drop_value)),
			)
		}
		_ => Err(AstError::UnexpectedToken {
			expected: "immutable in the same unit as drop".to_string(),
			fragment: immutable.fragment.clone(),
		}
		.into()),
	}
}

fn retag<T>(declared: &Declared<WithSpan>, value: T) -> Declared<T> {
	Declared {
		value,
		fragment: declared.fragment.clone(),
	}
}

#[cfg(test)]
mod tests;
