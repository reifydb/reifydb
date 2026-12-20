// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_value::value::Value;

use crate::chaos::operator::{
	compare::{Tolerances, compare, contains_all},
	view::{MaterializedView, OutputKey, RowKey},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
	AtLeast,

	AtMost,

	Exactly,
}

pub trait Expectation {
	fn check(
		&self,
		actual: &MaterializedView,
		projection: &[usize],
		tolerances: &[Option<f64>],
		bound: Bound,
	) -> Result<(), String>;
}

impl Expectation for Vec<Vec<Value>> {
	fn check(
		&self,
		actual: &MaterializedView,
		projection: &[usize],
		tolerances: &[Option<f64>],
		bound: Bound,
	) -> Result<(), String> {
		let published = actual.projected(projection);
		let missing = || {
			format!("a row the model requires is missing from the view or holds the wrong value.\n  \
				 published: {published:?}\n  required: {self:?}")
		};
		let extra = || {
			format!("the operator published a row the model never produced.\n  published: \
				 {published:?}\n  permitted: {self:?}")
		};
		match bound {
			Bound::AtLeast => contains_all(&published, self, tolerances).then_some(()).ok_or_else(missing),
			Bound::AtMost => contains_all(self, &published, tolerances).then_some(()).ok_or_else(extra),
			Bound::Exactly => {
				if !contains_all(&published, self, tolerances) {
					return Err(missing());
				}
				if !contains_all(self, &published, tolerances) {
					return Err(extra());
				}
				Ok(())
			}
		}
	}
}

#[derive(Debug, Clone)]
pub struct KeyedMultiset {
	pub key: RowKey,
	pub rows: Vec<Vec<Value>>,
}

impl KeyedMultiset {
	pub fn new(key: RowKey, rows: Vec<Vec<Value>>) -> Self {
		Self {
			key,
			rows,
		}
	}
}

impl Expectation for KeyedMultiset {
	fn check(
		&self,
		actual: &MaterializedView,
		projection: &[usize],
		tolerances: &[Option<f64>],
		bound: Bound,
	) -> Result<(), String> {
		let published = actual.rekey(&self.key);
		if !published.incoherent.is_empty() {
			return Err(format!(
				"the published view holds rows its own key {:?} cannot tell apart, which is what a row \
				 minted over one already published looks like: {:?}",
				self.key, published.incoherent
			));
		}

		self.rows.check(actual, projection, tolerances, bound)
	}
}

#[derive(Debug, Clone)]
pub struct ViewClaim {
	pub view: MaterializedView,
	pub key_columns: Vec<String>,
	pub tolerances: Tolerances,

	pub unconstrained: BTreeSet<OutputKey>,
}

impl ViewClaim {
	pub fn new(view: MaterializedView, key_columns: Vec<String>, tolerances: Tolerances) -> Self {
		Self {
			view,
			key_columns,
			tolerances,
			unconstrained: BTreeSet::new(),
		}
	}

	pub fn with_unconstrained(mut self, keys: BTreeSet<OutputKey>) -> Self {
		self.unconstrained = keys;
		self
	}
}

impl Expectation for ViewClaim {
	fn check(
		&self,
		actual: &MaterializedView,
		_projection: &[usize],
		_tolerances: &[Option<f64>],
		bound: Bound,
	) -> Result<(), String> {
		if !self.view.incoherent.is_empty() {
			return Err(format!(
				"the claim's own view holds rows its key columns {:?} cannot tell apart, so no operator \
				 could satisfy it: {:?}",
				self.key_columns, self.view.incoherent
			));
		}

		let published = actual.rekey(&RowKey::columns(self.key_columns.clone()));

		if !published.incoherent.is_empty() {
			return Err(format!(
				"the published view holds rows the claim's key columns {:?} cannot tell apart: {:?}",
				self.key_columns, published.incoherent
			));
		}
		let mut result = compare(&published, &self.view, &self.tolerances);
		result.only_in_oracle.retain(|key| !self.unconstrained.contains(key));
		result.only_in_operator.retain(|key| !self.unconstrained.contains(key));
		result.divergent.retain(|row| !self.unconstrained.contains(&row.key));
		let breached = match bound {
			Bound::AtLeast => !result.only_in_oracle.is_empty() || !result.divergent.is_empty(),
			Bound::AtMost => !result.only_in_operator.is_empty() || !result.divergent.is_empty(),
			Bound::Exactly => !result.is_match(),
		};
		if breached {
			return Err(result.format_failure(&[format!("claim bound: {bound:?}")], 5));
		}
		Ok(())
	}
}

impl<E: Expectation> Expectation for Option<E> {
	fn check(
		&self,
		actual: &MaterializedView,
		projection: &[usize],
		tolerances: &[Option<f64>],
		bound: Bound,
	) -> Result<(), String> {
		match self {
			Some(claim) => claim.check(actual, projection, tolerances, bound),
			None => Ok(()),
		}
	}
}

#[cfg(test)]
mod tests;
