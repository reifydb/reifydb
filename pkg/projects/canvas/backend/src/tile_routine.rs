// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb::{
	Value,
	arrow_array::{Array, ArrayRef},
	arrow_schema::FieldRef,
	core::value::column::factory::{any_typed, blob, int32, uint16},
	routine::abi::{
		Arity, Function, FunctionKind, Prepared, Routine, RoutineInfo,
		broadcast::row_of,
		context::{FunctionContext, check_lengths},
		error::RoutineError,
		parity,
	},
	value::value::{
		blob::Blob,
		column_view::{ColumnView, ViewData},
		value_type::ValueType,
	},
};

use crate::{
	TileEdit, decode_edit, decode_tile, encode_tile, pack_tile,
	sprite::{
		blobs, coordinate, edit_list, edit_list_rows, edit_list_type, first_value, parse_pixels, parse_sprite,
		texts,
	},
	tile_key,
};

#[derive(Clone, Copy)]
pub(crate) enum TileFunction {
	TileKey,
	EditPixels,
	TileKeys,
	PixelCount,
	Paint,
	ParsePixels,
	ParseSprite,
	Pack,
}

pub(crate) struct TileRoutine {
	pub(crate) info: RoutineInfo,
	pub(crate) function: TileFunction,
}

impl<'a> Routine<FunctionContext<'a>> for TileRoutine {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		match self.function {
			TileFunction::TileKey | TileFunction::EditPixels => ValueType::Uint16,
			TileFunction::TileKeys => ValueType::List(Box::new(ValueType::Uint16)),
			TileFunction::PixelCount => ValueType::Int32,
			TileFunction::Paint | TileFunction::Pack => ValueType::Blob,
			TileFunction::ParsePixels | TileFunction::ParseSprite => edit_list_type(),
		}
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let rows = ctx.row_count;
		let tiles = &args[args.len() - 1];
		match self.function {
			TileFunction::TileKey => edit_rows(ctx, tiles, |edit| tile_key(edit.tx, edit.ty)),
			TileFunction::EditPixels => edit_rows(ctx, tiles, |edit| edit.pixels.len() as u16),
			TileFunction::TileKeys => {
				let edits = decode_edits(ctx, tiles)?;
				let mut keys: Vec<u16> = edits.iter().map(|edit| tile_key(edit.tx, edit.ty)).collect();
				keys.sort_unstable();
				keys.dedup();
				let list = Value::List(keys.into_iter().map(Value::Uint16).collect());
				Ok(any_typed(
					ctx.fragment.text(),
					(0..rows).map(|_| list.clone()),
					ValueType::List(Box::new(ValueType::Uint16)),
				))
			}
			TileFunction::PixelCount => {
				let edits = decode_edits(ctx, tiles)?;
				let count = edits.iter().map(|edit| edit.pixels.len() as i32).sum::<i32>();
				Ok(int32(ctx.fragment.text(), (0..rows).map(|_| count)))
			}
			TileFunction::Paint => paint_rows(ctx, &group_by_tile(decode_edits(ctx, tiles)?), args),
			TileFunction::Pack => pack_rows(ctx, args),
			TileFunction::ParsePixels => {
				let pixels = texts(&first_value(&args[0])?).map_err(|reason| failed(ctx, reason))?;
				edit_list_rows(ctx, parse_pixels(&pixels).map_err(|reason| failed(ctx, reason))?)
			}
			TileFunction::ParseSprite => {
				let x = coordinate(&first_value(&args[0])?).map_err(|reason| failed(ctx, reason))?;
				let y = coordinate(&first_value(&args[1])?).map_err(|reason| failed(ctx, reason))?;
				let rows = texts(&first_value(&args[2])?).map_err(|reason| failed(ctx, reason))?;
				let legend = texts(&first_value(&args[3])?).map_err(|reason| failed(ctx, reason))?;
				edit_list_rows(
					ctx,
					parse_sprite(x, y, &rows, &legend).map_err(|reason| failed(ctx, reason))?,
				)
			}
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let tiles = &args[args.len() - 1];
		match self.function {
			TileFunction::TileKey => edit_value(ctx, tiles, |edit| tile_key(edit.tx, edit.ty)),
			TileFunction::EditPixels => edit_value(ctx, tiles, |edit| edit.pixels.len() as u16),
			TileFunction::TileKeys => {
				let edits = decode_edit_values(ctx, tiles)?;
				let mut keys: Vec<u16> = edits.iter().map(|edit| tile_key(edit.tx, edit.ty)).collect();
				keys.sort_unstable();
				keys.dedup();
				Ok(Value::List(keys.into_iter().map(Value::Uint16).collect()))
			}
			TileFunction::PixelCount => {
				let edits = decode_edit_values(ctx, tiles)?;
				Ok(Value::Int32(edits.iter().map(|edit| edit.pixels.len() as i32).sum::<i32>()))
			}
			TileFunction::Paint => paint_value(ctx, &group_by_tile(decode_edit_values(ctx, tiles)?), args),
			TileFunction::Pack => pack_value(ctx, args),
			TileFunction::ParsePixels => {
				let pixels = texts(&args[0]).map_err(|reason| failed(ctx, reason))?;
				Ok(edit_list_value(parse_pixels(&pixels).map_err(|reason| failed(ctx, reason))?))
			}
			TileFunction::ParseSprite => {
				let x = coordinate(&args[0]).map_err(|reason| failed(ctx, reason))?;
				let y = coordinate(&args[1]).map_err(|reason| failed(ctx, reason))?;
				let rows = texts(&args[2]).map_err(|reason| failed(ctx, reason))?;
				let legend = texts(&args[3]).map_err(|reason| failed(ctx, reason))?;
				Ok(edit_list_value(
					parse_sprite(x, y, &rows, &legend).map_err(|reason| failed(ctx, reason))?,
				))
			}
		}
	}
}

type EditsByTile = HashMap<u16, Vec<(usize, u8)>>;

fn edit_list_value(edits: Vec<Vec<u8>>) -> Value {
	Value::List(edits.into_iter().map(|edit| Value::Blob(Blob::new(edit))).collect())
}

fn blob_value<'v>(ctx: &FunctionContext<'_>, index: usize, value: &'v Value) -> Result<&'v Blob, RoutineError> {
	match value {
		Value::Blob(blob) => Ok(blob),
		other => Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: index,
			expected: vec![ValueType::Blob],
			actual: other.get_type(),
		}),
	}
}

fn decode_edit_values(ctx: &FunctionContext<'_>, tiles: &Value) -> Result<Vec<TileEdit>, RoutineError> {
	edit_list(tiles)
		.map_err(|reason| failed(ctx, reason))?
		.into_iter()
		.map(|edit| decode_edit(&edit))
		.collect::<Result<Vec<_>, _>>()
		.map_err(|reason| failed(ctx, reason))
}

fn edit_value(ctx: &FunctionContext<'_>, tiles: &Value, value: fn(&TileEdit) -> u16) -> Result<Value, RoutineError> {
	let edit = decode_edit(blob_value(ctx, 0, tiles)?.as_bytes()).map_err(|reason| failed(ctx, reason))?;
	Ok(Value::Uint16(value(&edit)))
}

fn paint_value(ctx: &FunctionContext<'_>, by_tile: &EditsByTile, args: &[Value]) -> Result<Value, RoutineError> {
	let tile = blob_value(ctx, 0, &args[0])?;
	let key = match &args[1] {
		Value::Uint16(key) => *key,
		other => {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Uint16],
				actual: other.get_type(),
			});
		}
	};
	let edit = by_tile.get(&key).ok_or_else(|| failed(ctx, format!("tile {key} has no edit")))?;
	let mut pixels = decode_tile(tile.as_bytes()).map_err(|reason| failed(ctx, reason))?;
	for &(index, color) in edit {
		pixels[index] = color;
	}
	Ok(Value::Blob(Blob::new(encode_tile(&pixels))))
}

fn pack_value(ctx: &FunctionContext<'_>, args: &[Value]) -> Result<Value, RoutineError> {
	let Value::Uint16(key) = &args[0] else {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: 0,
			expected: vec![ValueType::Uint16],
			actual: args[0].get_type(),
		});
	};
	let tile = blob_value(ctx, 1, &args[1])?;
	Ok(Value::Blob(Blob::new(pack_tile(*key, tile.as_bytes()))))
}

pub(crate) fn failed(ctx: &FunctionContext<'_>, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

fn decode_edits(ctx: &FunctionContext<'_>, tiles: &(FieldRef, ArrayRef)) -> Result<Vec<TileEdit>, RoutineError> {
	edit_list(&ColumnView::try_from(tiles)?.get_value(0))
		.map_err(|reason| failed(ctx, reason))?
		.into_iter()
		.map(|edit| decode_edit(&edit))
		.collect::<Result<Vec<_>, _>>()
		.map_err(|reason| failed(ctx, reason))
}

fn edit_rows(
	ctx: &FunctionContext<'_>,
	tiles: &(FieldRef, ArrayRef),
	value: fn(&TileEdit) -> u16,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let view = ColumnView::try_from(tiles)?;
	let edits = blobs(ctx, 0, &view)?;
	let mut keys = Vec::with_capacity(ctx.row_count);
	for row in 0..ctx.row_count {
		let edit = decode_edit(edits.value(row_of(edits.len(), row))).map_err(|reason| failed(ctx, reason))?;
		keys.push(value(&edit));
	}
	Ok(uint16(ctx.fragment.text(), keys))
}

fn group_by_tile(edits: Vec<TileEdit>) -> EditsByTile {
	let mut by_tile: EditsByTile = HashMap::new();
	for edit in edits {
		by_tile.entry(tile_key(edit.tx, edit.ty)).or_default().extend(edit.pixels);
	}
	by_tile
}

fn paint_rows(
	ctx: &FunctionContext<'_>,
	by_tile: &EditsByTile,
	args: &[(FieldRef, ArrayRef)],
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let tiles_view = ColumnView::try_from(&args[0])?;
	let tiles = blobs(ctx, 0, &tiles_view)?;
	let keys_view = ColumnView::try_from(&args[1])?;
	let keys = match &keys_view.data {
		ViewData::Uint16(keys) => keys,
		_ => {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Uint16],
				actual: keys_view.get_type(),
			});
		}
	};
	let mut painted = Vec::with_capacity(ctx.row_count);
	for row in 0..ctx.row_count {
		let key = keys.value(row_of(keys.len(), row));
		let edit = by_tile.get(&key).ok_or_else(|| failed(ctx, format!("tile {key} has no edit")))?;
		let mut pixels =
			decode_tile(tiles.value(row_of(tiles.len(), row))).map_err(|reason| failed(ctx, reason))?;
		for &(index, color) in edit {
			pixels[index] = color;
		}
		painted.push(Blob::new(encode_tile(&pixels)));
	}
	Ok(blob(ctx.fragment.text(), painted))
}

fn pack_rows(ctx: &FunctionContext<'_>, args: &[(FieldRef, ArrayRef)]) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let keys_view = ColumnView::try_from(&args[0])?;
	let ViewData::Uint16(keys) = &keys_view.data else {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: 0,
			expected: vec![ValueType::Uint16],
			actual: keys_view.get_type(),
		});
	};
	let tiles_view = ColumnView::try_from(&args[1])?;
	let tiles = blobs(ctx, 1, &tiles_view)?;
	let packed = (0..ctx.row_count).map(|row| {
		Blob::new(pack_tile(keys.value(row_of(keys.len(), row)), tiles.value(row_of(tiles.len(), row))))
	});
	Ok(blob(ctx.fragment.text(), packed.collect::<Vec<_>>()))
}

impl Function for TileRoutine {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		match self.function {
			TileFunction::Paint => Arity::Exact(3),
			TileFunction::Pack => Arity::Exact(2),
			TileFunction::ParseSprite => Arity::Exact(4),
			TileFunction::ParsePixels => Arity::Exact(1),
			TileFunction::TileKey
			| TileFunction::EditPixels
			| TileFunction::TileKeys
			| TileFunction::PixelCount => Arity::Exact(1),
		}
	}

	fn prepare(
		&self,
		ctx: &mut FunctionContext<'_>,
		constants: &[Option<&(FieldRef, ArrayRef)>],
	) -> Result<Option<Prepared>, RoutineError> {
		match (self.function, constants.get(2).copied().flatten()) {
			(TileFunction::Paint, Some(tiles)) => {
				let prepared: Prepared = Arc::new(group_by_tile(decode_edits(ctx, tiles)?));
				Ok(Some(prepared))
			}
			_ => Ok(None),
		}
	}

	fn execute_prepared(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[(FieldRef, ArrayRef)],
		prepared: Option<&Prepared>,
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		match prepared.and_then(|prepared| prepared.downcast_ref::<EditsByTile>()) {
			Some(by_tile) => {
				let result = check_lengths(ctx, args).and_then(|()| paint_rows(ctx, by_tile, args));
				parity::prepared(self, ctx, args, prepared, &result);
				result
			}
			None => self.call(ctx, args),
		}
	}

	fn prepare_value(
		&self,
		ctx: &mut FunctionContext<'_>,
		constants: &[Option<&Value>],
	) -> Result<Option<Prepared>, RoutineError> {
		match (self.function, constants.get(2).copied().flatten()) {
			(TileFunction::Paint, Some(tiles)) => {
				let prepared: Prepared = Arc::new(group_by_tile(decode_edit_values(ctx, tiles)?));
				Ok(Some(prepared))
			}
			_ => Ok(None),
		}
	}

	fn execute_prepared_value(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[Value],
		prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		match prepared.and_then(|prepared| prepared.downcast_ref::<EditsByTile>()) {
			Some(by_tile) => paint_value(ctx, by_tile, args),
			None => self.execute_value(ctx, args),
		}
	}
}
