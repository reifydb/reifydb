// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	fmt::Write,
};

use reifydb_value::value::Value;

use crate::chaos::operator::view::{MaterializedRow, MaterializedView, OutputKey};

const COL_NAME_CAP: usize = 24;
const VALUE_CAP: usize = 30;
const TOL_CAP: usize = 12;

#[derive(Debug, Clone, Default)]
pub struct Tolerances(pub HashMap<String, f64>);

impl Tolerances {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn with(mut self, column: impl Into<String>, tol: f64) -> Self {
		self.0.insert(column.into(), tol);
		self
	}

	pub fn get(&self, column: &str) -> Option<f64> {
		self.0.get(column).copied()
	}
}

#[derive(Debug, Clone)]
pub struct ColumnDiff {
	pub column: String,
	pub oracle_value: Option<Value>,
	pub operator_value: Option<Value>,

	pub tolerance: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct DivergentRow {
	pub key: OutputKey,
	pub column_diffs: Vec<ColumnDiff>,
}

#[derive(Debug, Clone, Default)]
pub struct ComparisonResult {
	pub only_in_oracle: Vec<OutputKey>,
	pub only_in_operator: Vec<OutputKey>,
	pub divergent: Vec<DivergentRow>,

	pub oracle_incoherent: Vec<String>,
	pub operator_incoherent: Vec<String>,
}

impl ComparisonResult {
	pub fn is_match(&self) -> bool {
		self.only_in_oracle.is_empty() && self.only_in_operator.is_empty() && self.divergent.is_empty()
	}

	pub fn is_coherent(&self) -> bool {
		self.oracle_incoherent.is_empty() && self.operator_incoherent.is_empty()
	}

	pub fn format_failure(&self, header_lines: &[String], divergent_shown_max: usize) -> String {
		let mut out = String::new();
		for line in header_lines {
			let _ = writeln!(out, "{line}");
		}
		let _ = writeln!(out, "ChaosOutcome divergence summary:");
		let _ = writeln!(out, "    only_in_oracle:    {}", self.only_in_oracle.len());
		let _ = writeln!(out, "    only_in_operator:  {}", self.only_in_operator.len());
		let _ = writeln!(
			out,
			"    divergent:         {} (showing first {})",
			self.divergent.len(),
			divergent_shown_max
		);
		let _ = writeln!(out, "    oracle keys not distinct:   {}", self.oracle_incoherent.len());
		let _ = writeln!(out, "    operator keys not distinct: {}", self.operator_incoherent.len());

		for (idx, dr) in self.divergent.iter().take(divergent_shown_max).enumerate() {
			let _ = writeln!(out);
			let _ = writeln!(
				out,
				"  --- divergence #{} -------------------------------------------------------",
				idx + 1
			);
			let _ = writeln!(out, "  key: {}", format_output_key(&dr.key));
			out.push_str(&render_divergence_table(&dr.column_diffs));
		}

		if !self.only_in_oracle.is_empty() {
			let _ = writeln!(out);
			let _ = writeln!(out, "  --- keys present in oracle but missing in operator (first 10) ---");
			for k in self.only_in_oracle.iter().take(10) {
				let _ = writeln!(out, "    {}", format_output_key(k));
			}
		}
		if !self.only_in_operator.is_empty() {
			let _ = writeln!(out);
			let _ = writeln!(out, "  --- keys present in operator but missing in oracle (first 10) ---");
			for k in self.only_in_operator.iter().take(10) {
				let _ = writeln!(out, "    {}", format_output_key(k));
			}
		}
		if !self.oracle_incoherent.is_empty() {
			let _ = writeln!(out);
			let _ = writeln!(out, "  --- the MODEL's own view cannot tell its rows apart (first 10) ---");
			let _ = writeln!(out, "      the claim is unsatisfiable; the operator is not at fault here");
			for line in self.oracle_incoherent.iter().take(10) {
				let _ = writeln!(out, "    {line}");
			}
		}
		if !self.operator_incoherent.is_empty() {
			let _ = writeln!(out);
			let _ = writeln!(
				out,
				"  --- the operator's published view cannot tell its rows apart (first 10) ---"
			);
			for line in self.operator_incoherent.iter().take(10) {
				let _ = writeln!(out, "    {line}");
			}
		}
		out
	}
}

fn render_divergence_table(diffs: &[ColumnDiff]) -> String {
	let headers: [&str; 5] = ["column", "oracle", "operator", "tol", "diff"];
	let caps: [usize; 5] = [COL_NAME_CAP, VALUE_CAP, VALUE_CAP, TOL_CAP, VALUE_CAP];

	let rows: Vec<[String; 5]> = diffs
		.iter()
		.map(|cd| {
			[
				truncate_to(cd.column.clone(), caps[0]),
				truncate_to(format_value_opt(&cd.oracle_value), caps[1]),
				truncate_to(format_value_opt(&cd.operator_value), caps[2]),
				truncate_to(format_tolerance(cd.tolerance), caps[3]),
				truncate_to(format_diff(&cd.oracle_value, &cd.operator_value), caps[4]),
			]
		})
		.collect();

	let widths = compute_widths(&headers, &rows);
	let separator = build_separator(&widths);
	let header_row = build_row(&headers.map(|s| s.to_string()), &widths);

	let mut out = String::new();
	let _ = writeln!(out, "{separator}");
	let _ = writeln!(out, "{header_row}");
	let _ = writeln!(out, "{separator}");
	for r in &rows {
		let _ = writeln!(out, "{}", build_row(r, &widths));
	}
	let _ = writeln!(out, "{separator}");
	out
}

fn compute_widths(headers: &[&str; 5], rows: &[[String; 5]]) -> [usize; 5] {
	let mut widths = [0usize; 5];
	for (i, h) in headers.iter().enumerate() {
		widths[i] = widths[i].max(h.chars().count());
	}
	for r in rows {
		for (i, cell) in r.iter().enumerate() {
			widths[i] = widths[i].max(cell.chars().count());
		}
	}
	widths
}

fn build_separator(widths: &[usize; 5]) -> String {
	let mut s = String::from("+");
	for w in widths {
		s.push_str(&"-".repeat(w + 2));
		s.push('+');
	}
	s
}

fn build_row(cells: &[String; 5], widths: &[usize; 5]) -> String {
	let mut s = String::from("|");
	for (i, cell) in cells.iter().enumerate() {
		s.push(' ');
		s.push_str(cell);
		let pad = widths[i].saturating_sub(cell.chars().count());
		s.push_str(&" ".repeat(pad));
		s.push(' ');
		s.push('|');
	}
	s
}

fn truncate_to(s: String, max: usize) -> String {
	if s.chars().count() <= max {
		s
	} else if max <= 1 {
		".".to_string()
	} else {
		let mut t: String = s.chars().take(max - 1).collect();
		t.push('.');
		t
	}
}

fn format_value_opt(v: &Option<Value>) -> String {
	match v {
		None => "<absent>".to_string(),
		Some(v) => format_value(v),
	}
}

fn format_value(v: &Value) -> String {
	match v {
		Value::None {
			..
		} => "<none>".into(),
		Value::Bool(b) => b.to_string(),
		Value::Int8(x) => x.to_string(),
		Value::Int16(x) => x.to_string(),
		Value::Int32(x) => x.to_string(),
		Value::Int64(x) => x.to_string(),
		Value::Int128(x) => x.to_string(),
		Value::Uint8(x) => x.to_string(),
		Value::Uint16(x) => x.to_string(),
		Value::Uint32(x) => x.to_string(),
		Value::Uint64(x) => x.to_string(),
		Value::Uint128(x) => x.to_string(),
		Value::Float32(f) => f.value().to_string(),
		Value::Float64(f) => f.value().to_string(),
		Value::Utf8(s) => s.clone(),
		other => format!("{other:?}"),
	}
}

fn format_output_key(key: &OutputKey) -> String {
	let parts: Vec<String> = key.as_slice().iter().map(format_value).collect();
	parts.join(", ")
}

fn format_tolerance(tol: Option<f64>) -> String {
	match tol {
		Some(t) => format!("{t:e}"),
		None => "exact".to_string(),
	}
}

fn format_diff(oracle: &Option<Value>, operator: &Option<Value>) -> String {
	let (Some(o), Some(p)) = (oracle, operator) else {
		return "--".to_string();
	};
	let (oo, pp) = (value_to_f64(o), value_to_f64(p));
	let (Some(of), Some(pf)) = (oo, pp) else {
		return if o == p {
			"(equal)".into()
		} else {
			"(differs)".into()
		};
	};
	let diff = pf - of;
	if is_integer_value(o) && is_integer_value(p) && diff.fract() == 0.0 && diff.abs() < (i64::MAX as f64) {
		format!("{:+}", diff as i64)
	} else {
		format!("{diff:+}")
	}
}

fn value_to_f64(v: &Value) -> Option<f64> {
	match v {
		Value::Float64(f) => Some(f.value()),
		Value::Float32(f) => Some(f.value() as f64),
		Value::Int8(x) => Some(*x as f64),
		Value::Int16(x) => Some(*x as f64),
		Value::Int32(x) => Some(*x as f64),
		Value::Int64(x) => Some(*x as f64),
		Value::Uint8(x) => Some(*x as f64),
		Value::Uint16(x) => Some(*x as f64),
		Value::Uint32(x) => Some(*x as f64),
		Value::Uint64(x) => Some(*x as f64),
		_ => None,
	}
}

fn is_integer_value(v: &Value) -> bool {
	matches!(
		v,
		Value::Int8(_)
			| Value::Int16(_) | Value::Int32(_)
			| Value::Int64(_) | Value::Uint8(_)
			| Value::Uint16(_) | Value::Uint32(_)
			| Value::Uint64(_)
	)
}

pub fn compare(operator: &MaterializedView, oracle: &MaterializedView, tolerances: &Tolerances) -> ComparisonResult {
	let oracle_keys: BTreeSet<&OutputKey> = oracle.rows.keys().collect();
	let operator_keys: BTreeSet<&OutputKey> = operator.rows.keys().collect();

	let only_in_oracle: Vec<OutputKey> = oracle_keys.difference(&operator_keys).map(|k| (*k).clone()).collect();
	let only_in_operator: Vec<OutputKey> = operator_keys.difference(&oracle_keys).map(|k| (*k).clone()).collect();
	let common: Vec<&&OutputKey> = oracle_keys.intersection(&operator_keys).collect();

	let mut divergent = Vec::new();
	for k in common {
		let oracle_row = oracle.rows.get(*k).unwrap();
		let operator_row = operator.rows.get(*k).unwrap();
		let column_diffs = diff_rows(oracle_row, operator_row, tolerances);
		if !column_diffs.is_empty() {
			divergent.push(DivergentRow {
				key: (*k).clone(),
				column_diffs,
			});
		}
	}

	ComparisonResult {
		only_in_oracle,
		only_in_operator,
		divergent,
		oracle_incoherent: oracle.incoherent.clone(),
		operator_incoherent: operator.incoherent.clone(),
	}
}

fn diff_rows(oracle: &MaterializedRow, operator: &MaterializedRow, tolerances: &Tolerances) -> Vec<ColumnDiff> {
	let mut all_columns: BTreeMap<&str, ()> = BTreeMap::new();
	for k in oracle.columns.keys() {
		all_columns.insert(k.as_str(), ());
	}
	for k in operator.columns.keys() {
		all_columns.insert(k.as_str(), ());
	}

	let mut diffs = Vec::new();
	for col in all_columns.keys() {
		let ov = oracle.columns.get(*col);
		let pv = operator.columns.get(*col);
		let tol = tolerances.get(col);
		if !values_match(ov, pv, tol) {
			diffs.push(ColumnDiff {
				column: (*col).to_string(),
				oracle_value: ov.cloned(),
				operator_value: pv.cloned(),
				tolerance: tol,
			});
		}
	}
	diffs
}

pub(crate) fn values_match(a: Option<&Value>, b: Option<&Value>, tol: Option<f64>) -> bool {
	match (a, b) {
		(None, None) => true,
		(Some(a), Some(b)) => match (a, b) {
			(Value::Float64(x), Value::Float64(y)) => match tol {
				Some(t) => (x.value() - y.value()).abs() <= t,
				None => x == y,
			},
			(Value::Float32(x), Value::Float32(y)) => match tol {
				Some(t) => ((x.value() as f64) - (y.value() as f64)).abs() <= t,
				None => x == y,
			},

			_ => a == b,
		},
		_ => false,
	}
}

pub fn contains_all(haystack: &[Vec<Value>], needles: &[Vec<Value>], tolerances: &[Option<f64>]) -> bool {
	let mut pool: Vec<&Vec<Value>> = haystack.iter().collect();
	for needle in needles {
		match pool.iter().position(|candidate| rows_match(candidate, needle, tolerances)) {
			Some(idx) => {
				pool.remove(idx);
			}
			None => return false,
		}
	}
	true
}

pub fn rows_match(a: &[Value], b: &[Value], tolerances: &[Option<f64>]) -> bool {
	if a.len() != b.len() {
		return false;
	}
	a.iter().zip(b.iter())
		.enumerate()
		.all(|(i, (x, y))| values_match(Some(x), Some(y), tolerances.get(i).copied().flatten()))
}

#[cfg(test)]
mod tests;
