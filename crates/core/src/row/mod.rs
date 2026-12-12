// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::{Constraint, TypeConstraint},
		datetime::TIME_COLUMN_NAME,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use serde::{Deserialize, Serialize};

use crate::{
	interface::catalog::column::Column,
	sort::{SortDirection, SortKey},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ttl {
	pub duration: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowSettings {
	pub ttl: Option<Ttl>,

	pub persistent: bool,
}

impl RowSettings {
	pub fn is_persistent(&self) -> bool {
		self.persistent
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinSpans {
	pub left: Option<Duration>,

	pub right: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinPick {
	pub keys: Vec<SortKey>,
}

impl JoinPick {
	pub fn by_time(direction: SortDirection) -> Self {
		Self {
			keys: vec![SortKey {
				column: Fragment::internal(TIME_COLUMN_NAME),
				direction,
			}],
		}
	}

	pub fn latest() -> Self {
		Self::by_time(SortDirection::Desc)
	}

	pub fn earliest() -> Self {
		Self::by_time(SortDirection::Asc)
	}
}

pub fn row_shape_from_columns(family: RowFamily, value: &[Column]) -> RowShape {
	{
		let fields = value
			.iter()
			.map(|col| {
				let constraint = match col.constraint.constraint() {
					Some(Constraint::Dictionary(dict_id, id_type)) => {
						let decoded = match col.constraint.get_type() {
							ValueType::DictionaryId(decoded) => decoded.spec(),
							declared => TypeSpec::bare(declared),
						};
						TypeConstraint::dictionary(*dict_id, *id_type, decoded)
							.optional_if(col.constraint.is_optional())
					}
					_ => col.constraint.clone(),
				};
				RowShapeField::new(col.name.clone(), constraint)
			})
			.collect();
		RowShape::new(family, fields)
	}
}

#[cfg(test)]
mod tests;
