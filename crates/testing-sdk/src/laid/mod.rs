// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
	tag::{TypeTag, ValueKind},
};
use reifydb_core::{
	common::ChangeVersion,
	interface::change::{Change, ChangeOrigin, Diff},
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{column::sink::in_process::EMIT_SYSTEM_COLUMNS, view::in_process::InProcessColumnsView},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		diff_type::DiffType,
		value_type::{ValueType, field::FieldType},
	},
};

#[derive(Debug, Clone)]
pub struct LaidRows {
	rows: Arc<[Row]>,
	layout: RowLayout,
}

impl LaidRows {
	pub fn new(rows: impl Into<Arc<[Row]>>, layout: RowLayout) -> Self {
		let rows: Arc<[Row]> = rows.into();
		assert_declared_optional(&layout, &rows);
		Self {
			rows,
			layout,
		}
	}

	pub fn rows(&self) -> &[Row] {
		&self.rows
	}

	pub fn layout(&self) -> &RowLayout {
		&self.layout
	}

	pub fn num_rows(&self) -> usize {
		self.rows.len()
	}
}

impl<'a> From<&'a LaidRows> for InProcessColumnsView<'a> {
	fn from(rows: &'a LaidRows) -> Self {
		InProcessColumnsView::new(&rows.rows, &rows.layout)
			.unwrap_or_else(|err| panic!("laid rows read through their layout: {err:?}"))
	}
}

#[derive(Debug, Clone)]
pub enum LaidDiff {
	Insert {
		post: LaidRows,
	},
	Update {
		pre: LaidRows,
		post: LaidRows,
	},
	Remove {
		pre: LaidRows,
	},
}

impl LaidDiff {
	pub fn new(diff: &Diff, layout: &RowLayout) -> Self {
		let laid = |rows: &Arc<[Row]>| LaidRows::new(Arc::clone(rows), layout.clone());
		match diff {
			Diff::Insert {
				post,
				..
			} => LaidDiff::Insert {
				post: laid(post),
			},
			Diff::Update {
				pre,
				post,
				..
			} => LaidDiff::Update {
				pre: laid(pre),
				post: laid(post),
			},
			Diff::Remove {
				pre,
				..
			} => LaidDiff::Remove {
				pre: laid(pre),
			},
		}
	}

	pub fn kind(&self) -> DiffType {
		match self {
			LaidDiff::Insert {
				..
			} => DiffType::Insert,
			LaidDiff::Update {
				..
			} => DiffType::Update,
			LaidDiff::Remove {
				..
			} => DiffType::Remove,
		}
	}

	pub fn pre(&self) -> Option<&LaidRows> {
		match self {
			LaidDiff::Insert {
				..
			} => None,
			LaidDiff::Update {
				pre,
				..
			}
			| LaidDiff::Remove {
				pre,
			} => Some(pre),
		}
	}

	pub fn post(&self) -> Option<&LaidRows> {
		match self {
			LaidDiff::Insert {
				post,
			}
			| LaidDiff::Update {
				post,
				..
			} => Some(post),
			LaidDiff::Remove {
				..
			} => None,
		}
	}
}

#[derive(Debug, Clone)]
pub struct LaidChange {
	pub origin: ChangeOrigin,
	pub diffs: Vec<LaidDiff>,
	pub version: ChangeVersion,
	pub changed_at: DateTime,
}

impl LaidChange {
	pub fn new(change: &Change, layout: &RowLayout) -> Self {
		Self {
			origin: change.origin.clone(),
			diffs: change.diffs.iter().map(|diff| LaidDiff::new(diff, layout)).collect(),
			version: change.version,
			changed_at: change.changed_at,
		}
	}
}

pub fn assert_declared_optional(layout: &RowLayout, rows: &[Row]) {
	let layout = rows_layout(layout, rows).unwrap_or_else(|err| panic!("rows read through their layout: {err:?}"));
	for column in layout.columns().iter().filter(|column| !column.name.starts_with('#')) {
		let Some(value_type) = &column.field_type.value_type else {
			continue;
		};
		if matches!(value_type, ValueType::Option(_) | ValueType::Any) {
			continue;
		}
		for (index, row) in rows.iter().enumerate() {
			if holds_slot(row, column.slot) && matches!(row.value(column.slot), Value::None { .. }) {
				panic!("column {} is declared {value_type} but row {index} holds none", column.name);
			}
		}
	}
}

pub fn assert_change_declared_optional(layout: &RowLayout, change: &Change) {
	for diff in change.diffs.iter() {
		if let Some(pre) = diff.pre() {
			assert_declared_optional(layout, pre);
		}
		if let Some(post) = diff.post() {
			assert_declared_optional(layout, post);
		}
	}
}

fn holds_slot(row: &Row, slot: RowSlot) -> bool {
	match slot {
		RowSlot::Overlay(index) => usize::from(index) < row.overlay().len(),
		RowSlot::Base {
			base,
			index,
		} => row.bases()
			.get(usize::from(base))
			.is_some_and(|base| usize::from(index) < base.shape().field_count()),
		RowSlot::Header {
			base,
			..
		} => row.bases().get(usize::from(base)).is_some(),
	}
}

pub fn sink_layout(columns: &[(&str, ValueKind, bool)]) -> Result<RowLayout, ValueError> {
	let user = columns
		.iter()
		.map(|(name, kind, optional)| {
			let value_type = TypeTag::new(*kind, 0).map_err(tag_error)?.to_type().map_err(tag_error)?;
			let value_type = match optional {
				true => ValueType::Option(Box::new(value_type)),
				false => value_type,
			};
			Ok((
				name.to_string(),
				FieldType {
					value_type: Some(value_type),
					..FieldType::default()
				},
			))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	RowLayout::overlay(user)?.with_system_columns(EMIT_SYSTEM_COLUMNS)
}

fn tag_error(err: impl ToString) -> ValueError {
	SdkError::Other(err.to_string()).into()
}
