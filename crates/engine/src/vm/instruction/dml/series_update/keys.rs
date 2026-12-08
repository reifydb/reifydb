// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::{
	expression::Expression,
	interface::catalog::{namespace::Namespace, series::Series},
	internal_error,
};
use reifydb_rql::query::QueryPlan;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	error::EngineError,
	vm::{instruction::dml::coerce::series_key, volcano::layout::RowLayout},
};

pub(crate) fn reject_series_row_key_assignment(
	namespace: &Namespace,
	series: &Series,
	input: &QueryPlan,
) -> Result<(), ValueError> {
	let QueryPlan::Patch(patch) = input else {
		return Err(internal_error!("update of series {} has no patch at the top of its input", series.name));
	};
	let key_column = series.key.column();
	for assignment in &patch.assignments {
		let Expression::Alias(alias) = assignment else {
			continue;
		};
		let name = alias.alias.name();
		if series.tag.is_some() && name == "tag" {
			return Err(EngineError::SeriesTagImmutable {
				series: format!("{}::{}", namespace.name(), series.name),
				fragment: alias.expression.full_fragment_owned(),
			}
			.into());
		}
		if name == key_column {
			return Err(EngineError::SeriesKeyImmutable {
				series: format!("{}::{}", namespace.name(), series.name),
				column: key_column.to_string(),
				fragment: alias.expression.full_fragment_owned(),
			}
			.into());
		}
	}
	Ok(())
}

pub(crate) fn series_key_slot(series: &Series, layout: &RowLayout, operation: &str) -> Result<RowSlot, ValueError> {
	let key_column = series.key.column();
	layout.user_columns().find(|column| column.name == key_column).map(|column| column.slot).ok_or_else(|| {
		internal_error!("{} of series {} has no key column {} in its input", operation, series.name, key_column)
	})
}

pub(crate) fn series_update_key(series: &Series, row: &Row, slot: RowSlot) -> Result<u64, ValueError> {
	let value = row.value(slot);
	match series_key(series, &value)? {
		Some(key) => Ok(key),
		None => Err(internal_error!("update of series {} reads a row without a key", series.name)),
	}
}

pub(crate) fn series_tag_slot(layout: &RowLayout, has_tag: bool) -> Option<RowSlot> {
	if !has_tag {
		return None;
	}
	layout.user_columns()
		.find(|column| column.name == "tag")
		.filter(|column| {
			column.field_type.value_type.as_ref().map(ValueType::inner_type) == Some(&ValueType::Uint8)
		})
		.map(|column| column.slot)
}
