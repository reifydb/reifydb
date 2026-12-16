// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, slice::Iter};

use reifydb_value::value::Value;

use crate::row::view::{Row, RowBase};

pub(crate) struct ComparedValues<'row> {
	bases: Iter<'row, RowBase>,
	base: Option<(&'row RowBase, Range<usize>)>,
	overlay: Iter<'row, Value>,
}

impl<'row> ComparedValues<'row> {
	pub(crate) fn new(row: &'row Row) -> Self {
		ComparedValues {
			bases: row.bases.iter(),
			base: None,
			overlay: row.overlay().iter(),
		}
	}
}

impl Iterator for ComparedValues<'_> {
	type Item = Value;

	fn next(&mut self) -> Option<Value> {
		loop {
			if let Some((base, fields)) = self.base.as_mut()
				&& let Some(index) = fields.next()
			{
				return Some(base.value(index as u16));
			}
			let Some(base) = self.bases.next() else {
				return self.overlay.next().cloned();
			};
			self.base = Some((base, 0..base.shape.field_count()));
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let front = self.base.as_ref().map_or(0, |(_, fields)| fields.len());
		let lower = front.saturating_add(self.overlay.len());
		match self.bases.len() {
			0 => (lower, Some(lower)),
			_ => (lower, None),
		}
	}
}
