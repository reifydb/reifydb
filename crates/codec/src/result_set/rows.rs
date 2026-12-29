// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::{Deref, DerefMut},
	slice, vec,
};

use crate::row::view::Row;

#[derive(Debug, Clone, PartialEq)]
pub struct Rows(Vec<Row>);

impl Rows {
	pub fn new(rows: Vec<Row>) -> Self {
		Self(rows)
	}

	pub fn into_vec(self) -> Vec<Row> {
		self.0
	}
}

impl Deref for Rows {
	type Target = Vec<Row>;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl DerefMut for Rows {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.0
	}
}

impl IntoIterator for Rows {
	type Item = Row;
	type IntoIter = vec::IntoIter<Row>;

	fn into_iter(self) -> Self::IntoIter {
		self.0.into_iter()
	}
}

impl<'a> IntoIterator for &'a Rows {
	type Item = &'a Row;
	type IntoIter = slice::Iter<'a, Row>;

	fn into_iter(self) -> Self::IntoIter {
		self.0.iter()
	}
}
