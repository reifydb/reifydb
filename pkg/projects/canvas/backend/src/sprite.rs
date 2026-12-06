// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb::{
	Value,
	arrow_array::{ArrayRef, LargeBinaryArray},
	arrow_schema::FieldRef,
	core::value::column::factory::any_typed,
	routine::abi::{context::FunctionContext, error::RoutineError},
	value::{
		params::Params,
		value::{
			blob::Blob,
			column_view::{ColumnView, ViewData},
			value_type::ValueType,
		},
	},
};

use crate::{CANVAS, COLORS, TILE, encode_edit, sprite_size::SpriteSize};

pub(crate) fn edit_list_type() -> ValueType {
	ValueType::List(Box::new(ValueType::Blob))
}

pub(crate) fn first_value(arg: &(FieldRef, ArrayRef)) -> Result<Value, RoutineError> {
	Ok(ColumnView::try_from(arg)?.get_value(0))
}

pub(crate) fn edit_list_rows(
	ctx: &FunctionContext<'_>,
	edits: Vec<Vec<u8>>,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let list = Value::List(edits.into_iter().map(|edit| Value::Blob(Blob::new(edit))).collect());
	Ok(any_typed(ctx.fragment.text(), (0..ctx.row_count).map(|_| list.clone()), edit_list_type()))
}

pub(crate) fn texts(value: &Value) -> Result<Vec<String>, String> {
	match value {
		Value::List(items) => items.iter().map(text).collect(),
		Value::Any(inner) => texts(inner),
		other => Err(format!("expected a list of text, got {:?}", other.get_type())),
	}
}

fn text(value: &Value) -> Result<String, String> {
	match value {
		Value::Utf8(text) => Ok(text.clone()),
		Value::Any(inner) => text(inner),
		other => Err(format!("expected text, got {:?}", other.get_type())),
	}
}

pub(crate) fn coordinate(value: &Value) -> Result<u32, String> {
	match value {
		Value::Uint16(v) => Ok(u32::from(*v)),
		Value::Any(inner) => coordinate(inner),
		other => Err(format!("expected a uint16 coordinate, got {:?}", other.get_type())),
	}
}

pub(crate) fn parse_pixels(items: &[String]) -> Result<Vec<Vec<u8>>, String> {
	let mut seen: HashMap<(u32, u32), usize> = HashMap::new();
	let mut pixels = Vec::with_capacity(items.len());
	for (index, item) in items.iter().enumerate() {
		let n = index + 1;
		let malformed = || format!("pixel {n} \"{item}\" must be \"x,y,color\"");
		let parts: Vec<&str> = item.split(',').map(str::trim).collect();
		let [x, y, color] = parts.as_slice() else {
			return Err(malformed());
		};
		let (Ok(x), Ok(y), Ok(color)) = (x.parse::<u32>(), y.parse::<u32>(), color.parse::<u32>()) else {
			return Err(malformed());
		};
		if x >= CANVAS || y >= CANVAS {
			return Err(format!("pixel {n} at {x},{y} is outside the {CANVAS}x{CANVAS} canvas"));
		}
		if color >= COLORS as u32 {
			return Err(format!("pixel {n} color {color} is outside the palette 0..{}", COLORS - 1));
		}
		if let Some(first) = seen.insert((x, y), n) {
			return Err(format!("pixel {x},{y} is given twice (items {first} and {n})"));
		}
		pixels.push((x, y, color as u8));
	}
	Ok(tile_edits(pixels))
}

pub(crate) fn parse_sprite(x: u32, y: u32, rows: &[String], legend: &[String]) -> Result<Vec<Vec<u8>>, String> {
	let mut colors: HashMap<char, (u8, usize)> = HashMap::new();
	for (index, entry) in legend.iter().enumerate() {
		let n = index + 1;
		let malformed = || format!("legend {n} \"{entry}\" must be \"letter=color\"");
		let (key, color) = entry.split_once('=').ok_or_else(malformed)?;
		let mut chars = key.chars();
		let (Some(letter), None) = (chars.next(), chars.next()) else {
			return Err(malformed());
		};
		if letter == '.' {
			return Err(format!("legend {n} \".\" is reserved for \"leave the pixel as it is\""));
		}
		let color: u32 = color.parse().map_err(|_| malformed())?;
		if color >= COLORS as u32 {
			return Err(format!("legend {n} color {color} is outside the palette 0..{}", COLORS - 1));
		}
		if let Some((_, first)) = colors.insert(letter, (color as u8, n)) {
			return Err(format!("legend letter \"{letter}\" is given twice (entries {first} and {n})"));
		}
	}
	let width = rows.first().map_or(0, |row| row.chars().count());
	let height = rows.len();
	for (index, row) in rows.iter().enumerate() {
		let cells = row.chars().count();
		if cells != width {
			return Err(format!(
				"row {} has {cells} cells, row 1 has {width}; all rows must be the same length",
				index + 1
			));
		}
	}
	if width > SpriteSize::MAX.pixels() || height > SpriteSize::MAX.pixels() {
		return Err(format!(
			"sprite is {width}x{height}, max is {}x{}",
			SpriteSize::MAX.pixels(),
			SpriteSize::MAX.pixels()
		));
	}
	if width > 0 && height > 0 {
		let (end_x, end_y) = (x + width as u32 - 1, y + height as u32 - 1);
		if end_x >= CANVAS || end_y >= CANVAS {
			return Err(format!(
				"sprite {width}x{height} at {x},{y} ends at {end_x},{end_y}, past the canvas edge {}",
				CANVAS - 1
			));
		}
	}
	let mut pixels = Vec::new();
	for (r, row) in rows.iter().enumerate() {
		for (c, letter) in row.chars().enumerate() {
			if letter == '.' {
				continue;
			}
			let (color, _) = colors.get(&letter).ok_or_else(|| {
				format!("row {} column {} letter \"{letter}\" is not in the legend", r + 1, c + 1)
			})?;
			pixels.push((x + c as u32, y + r as u32, *color));
		}
	}
	Ok(tile_edits(pixels))
}

fn tile_edits(pixels: Vec<(u32, u32, u8)>) -> Vec<Vec<u8>> {
	let mut by_tile: BTreeMap<(u8, u8), Vec<(usize, u8)>> = BTreeMap::new();
	for (x, y, color) in pixels {
		let (x, y) = (x as usize, y as usize);
		let tile = ((x / TILE) as u8, (y / TILE) as u8);
		by_tile.entry(tile).or_default().push(((y % TILE) * TILE + x % TILE, color));
	}
	by_tile.into_iter().map(|((tx, ty), pixels)| encode_edit(tx, ty, &pixels)).collect()
}

pub(crate) fn edit_list(value: &Value) -> Result<Vec<Vec<u8>>, String> {
	let items = match value {
		Value::List(items) => items,
		Value::Any(inner) => return edit_list(inner),
		other => return Err(format!("expected a list of tile edits, got {:?}", other.get_type())),
	};
	items.iter()
		.map(|item| match item {
			Value::Blob(edit) => Ok(edit.as_bytes().to_vec()),
			other => Err(format!("expected a tile edit blob, got {:?}", other.get_type())),
		})
		.collect()
}

pub(crate) fn blobs<'v>(
	ctx: &FunctionContext<'_>,
	index: usize,
	view: &'v ColumnView<'v>,
) -> Result<&'v LargeBinaryArray, RoutineError> {
	match &view.data {
		ViewData::Blob {
			container,
			..
		} => Ok(container),
		_ => Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: index,
			expected: vec![ValueType::Blob],
			actual: view.get_type(),
		}),
	}
}

pub(crate) fn named(entries: &[(&str, Value)]) -> Params {
	let map: HashMap<String, Value> = entries.iter().map(|(k, v)| ((*k).to_string(), v.clone())).collect();
	Params::from(map)
}
