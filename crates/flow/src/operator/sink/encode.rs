// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, SourceRowBuilder},
	layout::names::NameLookup,
	shape::{RowFamily, field_writer::FieldWriter, registered::RegisteredRowShape},
	view::RowSlot,
};
use reifydb_model::{interface::catalog::column::Column as CatalogColumn, internal_error};
use reifydb_value::{error::ValueError, value::system_columns::SystemColumn};

use super::{SinkColumn, SinkRows};
use crate::error::FlowSinkError;

pub fn encode_rows(
	shape: &RegisteredRowShape,
	columns: &[CatalogColumn],
	rows: &SinkRows<'_>,
) -> Result<Vec<EncodedBytes>, ValueError> {
	let picks = NameLookup::new(columns.iter().map(|column| column.name.as_str()));
	let fields = shape
		.field_names()
		.enumerate()
		.map(|(index, name)| {
			picks.first(name)
				.map(|pick| (shape.field_writer(index), &rows.columns[pick]))
				.ok_or_else(|| internal_error!("shape field {} is not a sink column", name))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let encode = Encode {
		fields,
		rows,
	};
	match shape.family() {
		RowFamily::Table => encode.all(shape.allocate_table()),
		RowFamily::Series => encode.all(shape.allocate_series()),
		RowFamily::RingBuffer => encode.all(shape.allocate_ringbuffer()),
		RowFamily::Queue => encode.all(shape.allocate_queue()),
		other => Err(ValueError::from(FlowSinkError::NotASourceFamily {
			family: format!("{:?}", other),
		})),
	}
}

struct Encode<'a> {
	fields: Vec<(FieldWriter<'a>, &'a SinkColumn)>,
	rows: &'a SinkRows<'a>,
}

impl Encode<'_> {
	fn all<B: SourceRowBuilder + Clone>(&self, empty: B) -> Result<Vec<EncodedBytes>, ValueError> {
		self.rows
			.rows
			.iter()
			.enumerate()
			.map(|(row_idx, row)| {
				let mut encoded = empty.clone();
				let overlay = row.overlay();
				for (writer, column) in &self.fields {
					let owned;
					let value = match column {
						SinkColumn::Input(RowSlot::Overlay(index)) => {
							&overlay[usize::from(*index)]
						}
						SinkColumn::Input(slot) => {
							owned = row.value(*slot);
							&owned
						}
						SinkColumn::Replaced(values) => &values[row_idx],
					};
					writer.write(&mut encoded, value)?;
				}
				let time = self.rows.datetime(row_idx, SystemColumn::Time).ok_or_else(|| {
					ValueError::from(FlowSinkError::MissingSystemColumn {
						column: "time",
						row_idx,
					})
				})?;
				encoded.set_time(time);
				Ok(encoded.freeze_bytes())
			})
			.collect()
	}
}
