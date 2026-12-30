// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{WindowKind, WindowSize};
use reifydb_rql_plan::error::RqlError;
use reifydb_value::{error::ValueError, fragment::Fragment, value::duration::Duration};

use crate::plan::logical::{
	Compiler,
	operator_with::{reject_immutable_not_smaller_than_drop, window::ParsedConfig},
};

const WINDOWS_PER_ROW_MAX: u64 = 10_000;

impl Compiler {
	pub(crate) fn reject_span_past_nanoseconds(parsed: &ParsedConfig) -> Result<(), ValueError> {
		for span in [&parsed.duration, &parsed.slide_duration, &parsed.gap, &parsed.drop].into_iter().flatten()
		{
			span.value.as_nanos()?;
		}
		Ok(())
	}

	pub(crate) fn reject_immutable_not_smaller_than_drop(parsed: &ParsedConfig) -> Result<(), ValueError> {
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

	pub(crate) fn reject_pane_not_fitting(parsed: &ParsedConfig, window: Duration) -> Result<(), ValueError> {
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

	pub(crate) fn reject_slide_in_a_different_domain(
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

	pub(crate) fn reject_slide_of_zero(parsed: &ParsedConfig, slide: &WindowSize) -> Result<(), ValueError> {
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

	pub(crate) fn reject_too_many_windows(
		parsed: &ParsedConfig,
		size: &WindowSize,
		slide: &WindowSize,
	) -> Result<(), ValueError> {
		let windows = match (size, slide) {
			(WindowSize::Duration(size), WindowSize::Duration(slide)) => {
				size.as_nanos()?.unsigned_abs().div_ceil(slide.as_nanos()?.unsigned_abs())
			}
			(WindowSize::Slots(size), WindowSize::Slots(slide)) => size.div_ceil(*slide),
			_ => return Ok(()),
		};
		if windows <= WINDOWS_PER_ROW_MAX {
			return Ok(());
		}
		let slide_declared = Self::declared_slide(parsed);
		Err(RqlError::WindowSlideTooSmall {
			slide_value: Self::declared_text(slide_declared.as_ref()),
			window_value: Self::declared_text(Self::declared_size(parsed).as_ref()),
			windows,
			max: WINDOWS_PER_ROW_MAX,
			fragment: slide_declared.unwrap_or_else(|| parsed.window.clone()),
		}
		.into())
	}

	pub(crate) fn reject_slide_not_smaller_than_size(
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
}
