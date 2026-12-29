// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value,
		enum_variant::EnumVariant,
		sumtype::SumTypeId,
		value_type::{
			ValueType,
			field::FieldType,
			interned::{TypeEntry, TypeRef},
		},
	},
};

use crate::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};

pub type EnumVariants = HashMap<SumTypeId, (String, HashMap<u8, String>)>;

pub fn name_enums(
	layout: &RowLayout,
	rows: Vec<Row>,
	names: &EnumVariants,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let named: Vec<(usize, &String, &HashMap<u8, String>)> = layout
		.columns()
		.iter()
		.enumerate()
		.filter_map(|(index, column)| {
			column.field_type
				.sumtype
				.and_then(|id| names.get(&id))
				.map(|(r#enum, variants)| (index, r#enum, variants))
		})
		.collect();
	if named.is_empty() {
		return Ok((layout.clone(), rows));
	}
	let start = layout
		.columns()
		.iter()
		.filter_map(|column| match column.slot {
			RowSlot::Overlay(index) => Some(usize::from(index) + 1),
			_ => None,
		})
		.max()
		.unwrap_or(0);
	let mut columns = layout.columns().to_vec();
	for (offset, (index, r#enum, _)) in named.iter().enumerate() {
		let column = &layout.columns()[*index];
		let enum_type = ValueType::enum_named(r#enum.as_str());
		columns[*index] = LayoutColumn {
			name: column.name.strip_suffix("_tag").unwrap_or(&column.name).to_string(),
			field_type: FieldType {
				optional: column.field_type.optional,
				..FieldType::from(enum_type)
			},
			slot: RowSlot::Overlay(RowOverlayIndex::try_from(start + offset)?),
		};
	}
	let enum_types: Vec<TypeRef> =
		named.iter().map(|(_, r#enum, _)| TypeRef::of(TypeEntry::Name(r#enum.to_string()))).collect();
	let rows = rows
		.into_iter()
		.map(|row| {
			let mut cells = Vec::with_capacity(named.len());
			for ((index, r#enum, variants), enum_type) in named.iter().zip(&enum_types) {
				let column = &layout.columns()[*index];
				cells.push(match row.value(column.slot) {
					Value::Uint8(tag) => {
						let variant = variants.get(&tag).ok_or_else(|| {
							internal(format!(
								"tag {tag} of {} is outside its variants",
								column.name
							))
						})?;
						Value::Enum(
							EnumVariant::new(r#enum.as_str(), variant.clone()),
							enum_type.clone(),
						)
					}
					Value::None {
						..
					} => Value::none_of(ValueType::Enum(enum_type.clone())),
					other => {
						return Err(internal(format!(
							"sumtype tag column {} holds {:?}, not a uint8",
							column.name, other
						)));
					}
				});
			}
			let (bases, mut overlay) = row.into_parts();
			overlay.truncate(start);
			overlay.extend(cells);
			Ok(Row::new(bases, overlay))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	Ok((RowLayout::new(columns), rows))
}

fn internal(message: String) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "INTERNAL_ERROR".to_string(),
		message,
		..Diagnostic::default()
	}))
}
