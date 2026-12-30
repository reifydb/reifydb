// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use std::{env::var_os, path::PathBuf, sync::Arc};

use miniz_oxide::{
	deflate::{compress_to_vec, compress_to_vec_zlib},
	inflate::decompress_to_vec_with_limit,
};
use reifydb::{
	Database, IdentityId, Value,
	model::interface::catalog::config::ConfigKey,
	routine::abi::{RoutineInfo, registry::RoutinesConfigurator},
	value::{
		params::Params,
		value::{blob::Blob, duration::Duration},
	},
};

use crate::{
	png_routine::PngRoutine,
	sprite::named,
	tile_routine::{TileFunction, TileRoutine},
};

mod png_routine;
mod sprite;
mod sprite_size;
mod tile_routine;

pub const TILE: usize = 64;
pub const TILES_PER_SIDE: u8 = 128;
pub const TILE_BYTES: usize = TILE * TILE;
pub const COLORS: i32 = 64;
pub const CANVAS: u32 = (TILE * TILES_PER_SIDE as usize) as u32;

const DEFLATE_LEVEL: u8 = 3;

pub const PALETTE: [u32; COLORS as usize] = [
	0xffffff, 0x6d001a, 0xbe0039, 0xff4500, 0xffa800, 0xffd635, 0xfff8b8, 0x00a368, 0x00cc78, 0x7eed56, 0x00756f,
	0x009eaa, 0x00ccc0, 0x2450a4, 0x3690ea, 0x51e9f4, 0x493ac1, 0x6a5cff, 0x94b3ff, 0x811e9f, 0xb44ac0, 0xe4abff,
	0xde107f, 0xff3881, 0xff99aa, 0x6d482f, 0x9c6926, 0xffb470, 0x000000, 0x515252, 0x898d90, 0xd4d7d9, 0xffdba1,
	0xeec5a6, 0xd99a6c, 0xb3774e, 0x8c4f2e, 0x5a3220, 0x152c5e, 0x004d2c, 0x4a0f1d, 0x003c41, 0x30175a, 0x3e230a,
	0x454a16, 0x4a1441, 0x7a7f2a, 0x8fae8b, 0x688cb1, 0xc25b36, 0xc9a227, 0x4f6276, 0x9c6b8a, 0xc8b98a, 0xbff0cf,
	0xb1e7ff, 0xdfd0ff, 0xffd0da, 0xffe9d6, 0xc8fefd, 0x141516, 0xb0b3b5, 0x6d7072, 0x272b2f,
];
const CRC_TABLE: [u32; 256] = {
	let mut table = [0u32; 256];
	let mut n = 0;
	while n < 256 {
		let mut c = n as u32;
		let mut k = 0;
		while k < 8 {
			c = if c & 1 == 1 {
				0xedb8_8320 ^ (c >> 1)
			} else {
				c >> 1
			};
			k += 1;
		}
		table[n] = c;
		n += 1;
	}
	table
};

pub fn encode_tile(pixels: &[u8]) -> Vec<u8> {
	compress_to_vec(pixels, DEFLATE_LEVEL)
}

pub fn decode_tile(blob: &[u8]) -> Result<Vec<u8>, String> {
	let pixels = decompress_to_vec_with_limit(blob, TILE_BYTES + 1)
		.map_err(|e| format!("tile does not decode: {e:?}"))?;
	if pixels.len() != TILE_BYTES {
		return Err(format!("tile decodes to {} bytes, expected {TILE_BYTES}", pixels.len()));
	}
	Ok(pixels)
}

pub fn migration_path() -> PathBuf {
	var_os("MIGRATION_PATH")
		.map(PathBuf::from)
		.unwrap_or_else(|| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/migration")))
}

pub fn routines(routines: RoutinesConfigurator) -> RoutinesConfigurator {
	[
		("canvas::tile_key", TileFunction::TileKey),
		("canvas::edit_pixels", TileFunction::EditPixels),
		("canvas::tile_keys", TileFunction::TileKeys),
		("canvas::pixel_count", TileFunction::PixelCount),
		("canvas::paint", TileFunction::Paint),
		("canvas::parse_pixels", TileFunction::ParsePixels),
		("canvas::parse_sprite", TileFunction::ParseSprite),
		("canvas::pack", TileFunction::Pack),
	]
	.into_iter()
	.fold(routines, |routines, (name, function)| {
		routines.register_function(Arc::new(TileRoutine {
			info: RoutineInfo::new(name),
			function,
		}))
	})
	.register_function(Arc::new(PngRoutine {
		info: RoutineInfo::new("canvas::png"),
	}))
}

pub fn pack_tile(key: u16, blob: &[u8]) -> Vec<u8> {
	let mut packed = Vec::with_capacity(2 + blob.len());
	packed.extend_from_slice(&key.to_le_bytes());
	packed.extend_from_slice(blob);
	packed
}

pub fn shrink(tile: Vec<u8>, scale: usize) -> Vec<u8> {
	if scale == 1 {
		return tile;
	}
	let side = TILE / scale;
	let mut out = Vec::with_capacity(side * side);
	let mut counts = [0u32; COLORS as usize];
	let mut used = [0u8; COLORS as usize];
	for by in 0..side {
		for bx in 0..side {
			let mut n = 0;
			for y in by * scale..(by + 1) * scale {
				for &color in &tile[y * TILE + bx * scale..y * TILE + (bx + 1) * scale] {
					if counts[color as usize] == 0 {
						used[n] = color;
						n += 1;
					}
					counts[color as usize] += 1;
				}
			}
			let mut best = used[0];
			for &color in &used[1..n] {
				let (c, b) = (counts[color as usize], counts[best as usize]);
				if c > b || (c == b && color < best) {
					best = color;
				}
			}
			for &color in &used[..n] {
				counts[color as usize] = 0;
			}
			out.push(best);
		}
	}
	out
}

pub fn encode_png(width: u32, height: u32, indexes: &[u8]) -> Vec<u8> {
	let mut png = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
	let mut header = Vec::with_capacity(13);
	header.extend_from_slice(&width.to_be_bytes());
	header.extend_from_slice(&height.to_be_bytes());
	header.extend_from_slice(&[8, 3, 0, 0, 0]);
	png_chunk(&mut png, b"IHDR", &header);
	let palette: Vec<u8> =
		PALETTE.iter().flat_map(|rgb| [(rgb >> 16) as u8, (rgb >> 8) as u8, *rgb as u8]).collect();
	png_chunk(&mut png, b"PLTE", &palette);
	let row = width as usize;
	let mut raw = Vec::with_capacity((row + 1) * height as usize);
	for line in indexes.chunks(row) {
		raw.push(0);
		raw.extend_from_slice(line);
	}
	png_chunk(&mut png, b"IDAT", &compress_to_vec_zlib(&raw, DEFLATE_LEVEL));
	png_chunk(&mut png, b"IEND", &[]);
	png
}

fn png_chunk(png: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
	png.extend_from_slice(&(data.len() as u32).to_be_bytes());
	let start = png.len();
	png.extend_from_slice(kind);
	png.extend_from_slice(data);
	let crc = crc32(&png[start..]);
	png.extend_from_slice(&crc.to_be_bytes());
}

fn crc32(bytes: &[u8]) -> u32 {
	let mut c = 0xffff_ffffu32;
	for &b in bytes {
		c = CRC_TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
	}
	c ^ 0xffff_ffff
}

pub fn render_png(tiles: &[(u16, Vec<u8>)], scale: usize) -> Result<Vec<u8>, String> {
	let side = u16::from(TILES_PER_SIDE);
	let (mut x0, mut y0, mut x1, mut y1) = (side, side, 0u16, 0u16);
	for &(key, _) in tiles {
		let (tx, ty) = (key % side, key / side);
		x0 = x0.min(tx);
		y0 = y0.min(ty);
		x1 = x1.max(tx);
		y1 = y1.max(ty);
	}
	if tiles.is_empty() {
		return Err("no tiles to render".to_string());
	}
	let (w, h) = (usize::from(x1 - x0 + 1), usize::from(y1 - y0 + 1));
	let mut slots: Vec<Option<&[u8]>> = vec![None; w * h];
	for (key, pixels) in tiles {
		let (tx, ty) = (key % side, key / side);
		let slot = &mut slots[usize::from(ty - y0) * w + usize::from(tx - x0)];
		if slot.is_some() {
			return Err(format!("tile ({tx},{ty}) is given more than once"));
		}
		*slot = Some(pixels);
	}
	let block = TILE / scale;
	let (width, height) = (w * block, h * block);
	let mut image = vec![0u8; width * height];
	for (i, slot) in slots.iter().enumerate() {
		let (col, row) = (i % w, i / w);
		let pixels = slot.ok_or_else(|| {
			format!(
				"tile ({},{}) is missing from the area ({x0},{y0})..({x1},{y1})",
				x0 + col as u16,
				y0 + row as u16
			)
		})?;
		for y in 0..block {
			let at = (row * block + y) * width + col * block;
			image[at..at + block].copy_from_slice(&pixels[y * block..(y + 1) * block]);
		}
	}
	Ok(encode_png(width as u32, height as u32, &image))
}

pub fn configs() -> [(ConfigKey, Value); 1] {
	[(ConfigKey::LifecycleStartupDelay, Value::Duration(Duration::from_seconds_const(10)))]
}

pub struct TileEdit {
	pub tx: u8,
	pub ty: u8,
	pub pixels: Vec<(usize, u8)>,
}

pub fn tile_key(tx: u8, ty: u8) -> u16 {
	u16::from(ty) * u16::from(TILES_PER_SIDE) + u16::from(tx)
}

pub fn encode_edit(tx: u8, ty: u8, pixels: &[(usize, u8)]) -> Vec<u8> {
	let mut edit = Vec::with_capacity(2 + pixels.len() * 3);
	edit.push(tx);
	edit.push(ty);
	for &(index, color) in pixels {
		edit.extend_from_slice(&(index as u16).to_le_bytes());
		edit.push(color);
	}
	edit
}

pub fn decode_edit(edit: &[u8]) -> Result<TileEdit, String> {
	if edit.len() < 2 || (edit.len() - 2) % 3 != 0 {
		return Err(format!("malformed tile edit of {} bytes", edit.len()));
	}
	let (tx, ty) = (edit[0], edit[1]);
	if tx >= TILES_PER_SIDE || ty >= TILES_PER_SIDE {
		return Err(format!("tile ({tx},{ty}) is outside the canvas"));
	}
	let mut pixels = Vec::with_capacity((edit.len() - 2) / 3);
	for pixel in edit[2..].chunks(3) {
		let index = u16::from_le_bytes([pixel[0], pixel[1]]) as usize;
		let color = pixel[2];
		if index >= TILE_BYTES {
			return Err(format!("pixel index {index} is outside the tile"));
		}
		if i32::from(color) >= COLORS {
			return Err(format!("color {color} is outside the palette"));
		}
		pixels.push((index, color));
	}
	Ok(TileEdit {
		tx,
		ty,
		pixels,
	})
}

pub fn seed(db: &Database) -> Result<(), String> {
	for ty in 0..TILES_PER_SIDE {
		let mut missing = Vec::new();
		for tx in 0..TILES_PER_SIDE {
			if !tile_stored(db, tx, ty)? {
				missing.push(tx);
			}
		}
		insert_tiles(db, ty, &missing)?;
	}
	mark_ready(db)
}

fn mark_ready(db: &Database) -> Result<(), String> {
	let result_sets = db
		.query_as_root(
			"from canvas::state filter { key == \"canvas\" } aggregate { n: math::count(key) }",
			Params::None,
		)
		.map_err(|e| format!("read canvas state: {e:?}"))?;
	let marked = match result_sets.first().and_then(|f| f.rows().next()) {
		None => 0,
		Some(row) => row.get::<i64>("n").map_err(|e| format!("read canvas state count: {e:?}"))?.unwrap_or(0),
	};
	if marked > 0 {
		return Ok(());
	}
	db.command_as_root("insert canvas::state [{ key: \"canvas\", ready: true }]", Params::None)
		.map(|_| ())
		.map_err(|e| format!("mark canvas ready: {e:?}"))
}

fn tile_stored(db: &Database, tx: u8, ty: u8) -> Result<bool, String> {
	let result_sets = db
		.query_as_root(
			"from canvas::tile filter { tile == $tile } map { tile, pixels }",
			named(&[("tile", Value::Uint16(tile_key(tx, ty)))]),
		)
		.map_err(|e| format!("read tile ({tx},{ty}): {e:?}"))?;
	let mut rows = result_sets.iter().flat_map(|result_set| result_set.rows());
	let Some(row) = rows.next() else {
		return Ok(false);
	};
	if rows.next().is_some() {
		return Err(format!("tile ({tx},{ty}) is stored more than once"));
	}
	let pixels = row
		.get::<Blob>("pixels")
		.map_err(|e| format!("read pixels of tile ({tx},{ty}): {e:?}"))?
		.ok_or_else(|| format!("tile ({tx},{ty}) has no pixels"))?;
	decode_tile(pixels.as_bytes()).map(|_| true).map_err(|e| format!("tile ({tx},{ty}): {e}"))
}

fn insert_tiles(db: &Database, ty: u8, columns: &[u8]) -> Result<(), String> {
	if columns.is_empty() {
		return Ok(());
	}
	let white = Value::Blob(Blob::new(encode_tile(&[0u8; TILE_BYTES])));
	let rows = columns
		.iter()
		.map(|&tx| named(&[("tile", Value::Uint16(tile_key(tx, ty))), ("pixels", white.clone())]));
	let mut b = db.engine().bulk_insert(IdentityId::root());
	b.table("canvas::tile").rows(rows).done();
	b.execute().map(|_| ()).map_err(|e| format!("seed tile row {ty}: {e:?}"))
}
