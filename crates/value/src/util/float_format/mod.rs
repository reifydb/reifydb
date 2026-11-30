// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub fn format_f64(v: f64) -> String {
	if !v.is_finite() {
		return v.to_string();
	}
	if v == 0.0 {
		return "0".to_string();
	}
	let s = v.to_string();

	if !s.contains('.') || count_significant_digits(&s) <= 15 {
		return s;
	}
	let magnitude = v.abs().log10().floor() as i32;
	let decimal_places = (14 - magnitude).max(0) as usize;
	let s = format!("{:.prec$}", v, prec = decimal_places);
	if s.contains('.') {
		s.trim_end_matches('0').trim_end_matches('.').to_string()
	} else {
		s
	}
}

pub fn format_f32(v: f32) -> String {
	if !v.is_finite() {
		return v.to_string();
	}
	if v == 0.0 {
		return "0".to_string();
	}
	let s = v.to_string();

	if !s.contains('.') || count_significant_digits(&s) <= 7 {
		return s;
	}
	let magnitude = (v.abs() as f64).log10().floor() as i32;
	let decimal_places = (6 - magnitude).max(0) as usize;
	let s = format!("{:.prec$}", v, prec = decimal_places);
	if s.contains('.') {
		s.trim_end_matches('0').trim_end_matches('.').to_string()
	} else {
		s
	}
}

fn count_significant_digits(s: &str) -> usize {
	let s = s.strip_prefix('-').unwrap_or(s);

	let s = if let Some(pos) = s.find(['e', 'E']) {
		&s[..pos]
	} else {
		s
	};
	let s = s.trim_start_matches('0');
	let s = s.strip_prefix('.').map(|rest| rest.trim_start_matches('0')).unwrap_or(s);
	s.chars().filter(|c| c.is_ascii_digit()).count()
}

#[cfg(test)]
mod tests;
