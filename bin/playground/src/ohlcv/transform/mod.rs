// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct Derived {
	pub close: Vec<i64>,
	pub gap: Vec<i64>,
	pub upper: Vec<u64>,
	pub lower: Vec<u64>,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Ohlc {
	pub open: Vec<i64>,
	pub high: Vec<i64>,
	pub low: Vec<i64>,
	pub close: Vec<i64>,
}

fn overflow(what: &str, row: usize) -> String {
	format!("{what} overflows at row {row}")
}

pub fn forward(bars: &Ohlc, segments: &[Range<usize>]) -> Result<Derived, String> {
	let mut out = Derived::default();
	for segment in segments {
		let Some(first) = segment.clone().next() else {
			continue;
		};
		let mut prev_close = bars.close[first];
		for i in segment.clone() {
			let (open, high, low, close) = (bars.open[i], bars.high[i], bars.low[i], bars.close[i]);
			let gap = open.checked_sub(prev_close).ok_or_else(|| overflow("gap", i))?;
			let upper = high.checked_sub(open.max(close)).ok_or_else(|| overflow("upper", i))?;
			let lower = open.min(close).checked_sub(low).ok_or_else(|| overflow("lower", i))?;
			out.close.push(close);
			out.gap.push(gap);
			out.upper.push(u64::try_from(upper).map_err(|_| format!("high below body at row {i}"))?);
			out.lower.push(u64::try_from(lower).map_err(|_| format!("low above body at row {i}"))?);
			prev_close = close;
		}
	}
	Ok(out)
}

pub fn inverse(derived: &Derived, segments: &[Range<usize>]) -> Result<Ohlc, String> {
	let mut out = Ohlc::default();
	for segment in segments {
		let Some(first) = segment.clone().next() else {
			continue;
		};
		let mut prev_close = derived.close[first];
		for i in segment.clone() {
			let close = derived.close[i];
			let open = prev_close.checked_add(derived.gap[i]).ok_or_else(|| overflow("open", i))?;
			let upper = i64::try_from(derived.upper[i]).map_err(|_| overflow("upper", i))?;
			let lower = i64::try_from(derived.lower[i]).map_err(|_| overflow("lower", i))?;
			out.open.push(open);
			out.high.push(open.max(close).checked_add(upper).ok_or_else(|| overflow("high", i))?);
			out.low.push(open.min(close).checked_sub(lower).ok_or_else(|| overflow("low", i))?);
			out.close.push(close);
			prev_close = close;
		}
	}
	Ok(out)
}

#[cfg(test)]
mod tests;
