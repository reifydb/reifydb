// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb::{
	Value,
	routine::abi::{
		Arity, Function, FunctionKind, Prepared, Routine, RoutineInfo, context::FunctionContext,
		error::RoutineError,
	},
	value::value::{
		blob::Blob,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	TileEdit, decode_edit, decode_tile, encode_tile, pack_tile,
	sprite::{coordinate, edit_list, edit_list_type, parse_pixels, parse_sprite, texts},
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
			TileFunction::TileKeys => ValueType::list_of(ValueType::Uint16),
			TileFunction::PixelCount => ValueType::Int32,
			TileFunction::Paint | TileFunction::Pack => ValueType::Blob,
			TileFunction::ParsePixels | TileFunction::ParseSprite => edit_list_type(),
		}
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let tiles = &args[args.len() - 1];
		match self.function {
			TileFunction::TileKey => edit_value(ctx, tiles, |edit| tile_key(edit.tx, edit.ty)),
			TileFunction::EditPixels => edit_value(ctx, tiles, |edit| edit.pixels.len() as u16),
			TileFunction::TileKeys => {
				let edits = decode_edit_values(ctx, tiles)?;
				let mut keys: Vec<u16> = edits.iter().map(|edit| tile_key(edit.tx, edit.ty)).collect();
				keys.sort_unstable();
				keys.dedup();
				Ok(Value::list(
					keys.into_iter().map(Value::Uint16).collect(),
					TypeSpec::bare(ValueType::Uint16),
				))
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
	Value::list(
		edits.into_iter().map(|edit| Value::Blob(Blob::new(edit))).collect(),
		TypeSpec::bare(ValueType::Blob),
	)
}

fn blob_value<'v>(ctx: &FunctionContext<'_>, index: usize, value: &'v Value) -> Result<&'v Blob, RoutineError> {
	match value {
		Value::Blob(blob) => Ok(blob),
		other => Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index: index,
			expected: vec![ValueType::Blob],
			actual: TypeSpec::bare(other.get_type()),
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
				actual: TypeSpec::bare(other.get_type()),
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
			actual: TypeSpec::bare(args[0].get_type()),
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

fn group_by_tile(edits: Vec<TileEdit>) -> EditsByTile {
	let mut by_tile: EditsByTile = HashMap::new();
	for edit in edits {
		by_tile.entry(tile_key(edit.tx, edit.ty)).or_default().extend(edit.pixels);
	}
	by_tile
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

	fn execute_prepared(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[Value],
		prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		match prepared.and_then(|prepared| prepared.downcast_ref::<EditsByTile>()) {
			Some(by_tile) => paint_value(ctx, by_tile, args),
			None => self.execute(ctx, args),
		}
	}
}
