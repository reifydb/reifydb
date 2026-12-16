// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedRowBuilder;
use reifydb_value::params::Params;

use crate::bulk_insert::builder::{BulkInsertBuilder, ValidationMode};

#[derive(Debug, Clone)]
pub struct PendingSeriesInsert {
	pub namespace: String,
	pub series: String,
	pub rows: Vec<Params>,
	pub encoded: Vec<EncodedRowBuilder>,
}

impl PendingSeriesInsert {
	pub fn new(namespace: String, series: String) -> Self {
		Self {
			namespace,
			series,
			rows: Vec::new(),
			encoded: Vec::new(),
		}
	}

	pub fn add_encoded<I: IntoIterator<Item = EncodedRowBuilder>>(&mut self, iter: I) {
		self.encoded.extend(iter);
	}

	pub fn add_row(&mut self, params: Params) {
		self.rows.push(params);
	}

	pub fn add_rows<I: IntoIterator<Item = Params>>(&mut self, iter: I) {
		self.rows.extend(iter);
	}

	pub(crate) fn row_count(&self) -> usize {
		self.rows.len() + self.encoded.len()
	}
}

pub struct SeriesInsertBuilder<'a, 'e, V: ValidationMode> {
	parent: &'a mut BulkInsertBuilder<'e, V>,
	pending: PendingSeriesInsert,
}

impl<'a, 'e, V: ValidationMode> SeriesInsertBuilder<'a, 'e, V> {
	pub(crate) fn new(parent: &'a mut BulkInsertBuilder<'e, V>, namespace: String, series: String) -> Self {
		let pending = PendingSeriesInsert::new(namespace, series);
		Self {
			parent,
			pending,
		}
	}

	pub fn row(mut self, params: Params) -> Self {
		self.pending.add_row(params);
		self
	}

	pub fn rows<I>(mut self, iter: I) -> Self
	where
		I: IntoIterator<Item = Params>,
	{
		self.pending.add_rows(iter);
		self
	}

	pub fn encoded<I>(mut self, iter: I) -> Self
	where
		I: IntoIterator<Item = EncodedRowBuilder>,
	{
		self.pending.add_encoded(iter);
		self
	}

	pub fn done(self) -> &'a mut BulkInsertBuilder<'e, V> {
		self.parent.add_series_insert(self.pending);
		self.parent
	}
}
