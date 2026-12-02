// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use reifydb_value::value::{constraint::TypeConstraint, dictionary::DictionaryId};
use serde::{Deserialize, Serialize};

use crate::interface::catalog::{id::column::ColumnId, property::ColumnProperty};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
	pub id: ColumnId,
	pub name: String,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnProperty>,
	pub index: ColumnIndex,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnIndex(pub u8);

impl Deref for ColumnIndex {
	type Target = u8;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u8> for ColumnIndex {
	fn eq(&self, other: &u8) -> bool {
		self.0.eq(other)
	}
}

impl From<ColumnIndex> for u8 {
	fn from(value: ColumnIndex) -> Self {
		value.0
	}
}
