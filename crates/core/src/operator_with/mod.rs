// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, value::duration::Duration};
use serde::{Deserialize, Serialize};

use crate::{
	common::{WindowKind, WindowSize},
	error::CoreError,
	row::{JoinPick, JoinSpans},
};
pub mod codec;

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
