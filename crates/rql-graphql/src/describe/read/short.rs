// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	describe::{
		error::{DescribeError, DescribeFault},
		expression::{Expression, ExpressionPlace},
		model::{Step, Window, WindowKind},
		name::quoted_name,
		read::{
			reader::Reader,
			settings::{Columns, Settings},
		},
	},
	document::{Directive, position::Positioned},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShortWord {
	First,
	Last,
	Min,
	Max,
	Sum,
	Count,
	WindowStart,
	WindowEnd,
	WindowDuration,
}

impl ShortWord {
	pub(crate) fn parse(name: &str) -> Option<Self> {
		match name {
			"first" => Some(ShortWord::First),
			"last" => Some(ShortWord::Last),
			"min" => Some(ShortWord::Min),
			"max" => Some(ShortWord::Max),
			"sum" => Some(ShortWord::Sum),
			"count" => Some(ShortWord::Count),
			"windowStart" => Some(ShortWord::WindowStart),
			"windowEnd" => Some(ShortWord::WindowEnd),
			"windowDuration" => Some(ShortWord::WindowDuration),
			_ => None,
		}
	}

	fn function(self) -> &'static str {
		match self {
			ShortWord::First => "window::first_value",
			ShortWord::Last => "window::last_value",
			ShortWord::Min => "math::min",
			ShortWord::Max => "math::max",
			ShortWord::Sum => "math::sum",
			ShortWord::Count => "math::count",
			ShortWord::WindowStart => "window::start",
			ShortWord::WindowEnd => "window::end",
			ShortWord::WindowDuration => "window::duration",
		}
	}
}

impl<'a> Reader<'a> {
	pub(crate) fn short_calculation(
		&self,
		word: ShortWord,
		directive: &'a Positioned<Directive>,
		step: Option<&Step>,
		source: &Columns<'_>,
	) -> Result<Expression, DescribeError> {
		let annotation = directive.node.name.node.0.clone();
		let missing = match (word, step) {
			(
				ShortWord::WindowStart | ShortWord::WindowEnd | ShortWord::WindowDuration,
				None
				| Some(Step::Aggregate {
					..
				})
				| Some(Step::Window(Window {
					kind: WindowKind::Rolling {
						..
					},
					..
				})),
			) => Some(DescribeFault::MissingWindowStart {
				annotation,
			}),
			(
				ShortWord::First | ShortWord::Last,
				None
				| Some(Step::Aggregate {
					..
				}),
			) => Some(DescribeFault::MissingWindow {
				annotation,
			}),
			(_, None) => Some(DescribeFault::MissingGroup {
				annotation,
			}),
			_ => None,
		};
		if let Some(fault) = missing {
			return Err(self.source.error(fault, directive.pos));
		}
		let allowed: &[&str] = match word {
			ShortWord::WindowStart | ShortWord::WindowEnd | ShortWord::WindowDuration => &[],
			_ => &["of"],
		};
		let settings = Settings::of(self.source, directive, allowed)?;
		let column = settings.column("of", source)?;
		let column = match word {
			ShortWord::Count
			| ShortWord::WindowStart
			| ShortWord::WindowEnd
			| ShortWord::WindowDuration => column,
			_ => Some(settings.required("of", column)?),
		};
		let argument = column.map(|column| quoted_name(&column)).unwrap_or_default();
		let text = format!("{}({argument})", word.function());
		Expression::parse(&text, ExpressionPlace::View).map_err(|fault| self.source.error(fault, directive.pos))
	}
}
