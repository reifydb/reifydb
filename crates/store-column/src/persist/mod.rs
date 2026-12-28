// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	ops::Range,
	path::Path,
	sync::{Arc, OnceLock},
};

use postcard::{from_bytes, to_stdvec};
use reifydb_codec::row::layout::names::NameLookup;
use reifydb_model::value::stats::ValueRange;
use reifydb_runtime::io::fs::{FsError, Len, Pread, Pwrite};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::value_type::{ValueType, field::FieldType},
};
use serde::{Deserialize, Serialize};
use vortex_array::{
	ArrayContext,
	dtype::DType,
	serde::{SerializeOptions, SerializedArray},
};
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_flatbuffers::{FlatBuffer, WriteFlatBufferExt};
use vortex_session::{
	VortexSession,
	registry::{Id, ReadContext},
};

use crate::{
	block::{BlockData, BlockEncodingHeader, ColumnChunks},
	error::{StoreColumnError, fs, vortex},
	native::{dtype_of, nullable},
	stats::build_range,
};

const MAGIC: &[u8; 4] = b"BORG";
const VERSION: u16 = 1;
const PREFIX: usize = 10;

#[derive(Serialize, Deserialize)]
struct BlockFileHeader {
	align: u32,
	encodings: Vec<String>,
	columns: Vec<BorgColumn>,
	block_encoding: Option<BlockEncodingHeader>,
}

#[derive(Serialize, Deserialize)]
struct BorgColumn {
	name: String,
	ty: ValueType,
	nullable: bool,
	field_type: FieldType,
	dtype: Vec<u8>,
	chunks: Vec<BorgChunk>,
}

#[derive(Serialize, Deserialize)]
struct BorgChunk {
	offset: u64,
	len: u64,
	rows: u64,
	range: Option<ValueRange>,
}

pub fn serialize_block(data: &BlockData, session: &VortexSession) -> Result<Vec<u8>, ValueError> {
	let array_ctx = ArrayContext::empty();
	let options = SerializeOptions {
		offset: 0,
		include_padding: true,
	};
	let mut align = 1usize;
	let mut serialized = Vec::with_capacity(data.columns.len());
	for column in &data.columns {
		let dtype = expected_dtype(&column.field_type);
		let mut chunks = Vec::with_capacity(column.chunks.len());
		for chunk in &column.chunks {
			reifydb_assertions! {
				assert_eq!(
					chunk.dtype(),
					&dtype,
					"persist: a column of field type {:?} holds a chunk whose dtype differs from its field type, so reload would decode it against the wrong shape",
					column.field_type
				);
			}
			let parts = chunk
				.serialize(&array_ctx, session, &options)
				.map_err(|error| vortex("persist").into_error(error))?;
			if let Some(first) = parts.first() {
				align = align.max(first.alignment().as_usize());
			}
			let range = build_range(chunk, &column.field_type, session)?;
			chunks.push((parts, chunk.len(), range));
		}
		serialized.push((dtype, chunks));
	}
	let mut body: Vec<u8> = Vec::new();
	let mut columns = Vec::with_capacity(data.columns.len());
	for (((name, ty, nullable), column), (dtype, chunks)) in data.schema.iter().zip(&data.columns).zip(serialized) {
		let mut borg_chunks = Vec::with_capacity(chunks.len());
		for (parts, rows, range) in chunks {
			body.resize(align_up(body.len(), align), 0);
			let offset = body.len();
			reifydb_assertions! {
				assert_eq!(
					offset % align,
					0,
					"persist: chunk of column '{name}' starts at {offset}, not a multiple of the block alignment {align}, so a read would copy it"
				);
			}
			for part in &parts {
				body.extend_from_slice(part.as_slice());
			}
			borg_chunks.push(BorgChunk {
				offset: offset as u64,
				len: (body.len() - offset) as u64,
				rows: rows as u64,
				range,
			});
		}
		columns.push(BorgColumn {
			name: name.clone(),
			ty: ty.clone(),
			nullable: *nullable,
			field_type: column.field_type.clone(),
			dtype: dtype
				.write_flatbuffer_bytes()
				.map_err(|error| vortex("persist").into_error(error))?
				.as_slice()
				.to_vec(),
			chunks: borg_chunks,
		});
	}
	let header = BlockFileHeader {
		align: align as u32,
		encodings: array_ctx.to_ids().iter().map(|id| id.as_str().to_string()).collect(),
		columns,
		block_encoding: data.block_encoding.clone(),
	};
	let header = to_stdvec(&header).map_err(|err| StoreColumnError::PersistSerialize {
		reason: err.to_string(),
	})?;
	let header_len = u32::try_from(header.len()).map_err(|_| StoreColumnError::PersistSerialize {
		reason: format!("header of {} bytes does not fit u32", header.len()),
	})?;
	let mut out = Vec::with_capacity(PREFIX + header.len() + body.len());
	out.extend_from_slice(MAGIC);
	out.extend_from_slice(&VERSION.to_le_bytes());
	out.extend_from_slice(&header_len.to_le_bytes());
	out.extend_from_slice(&header);
	out.resize(align_up(out.len(), align), 0);
	out.extend_from_slice(&body);
	Ok(out)
}

pub struct BlockHandle<R: Pread + Len> {
	file: R,
	header: BlockFileHeader,
	data_start: u64,
	session: VortexSession,
	positions: OnceLock<HashMap<String, usize>>,
}

impl<R: Pread + Len> BlockHandle<R> {
	pub fn open(file: R, session: VortexSession) -> Result<Self, ValueError> {
		let len = file.len().map_err(|error| fs("open").into_error(error))?;
		let mut prefix = [0u8; PREFIX];
		if !read_exact(&file, 0, &mut prefix).map_err(|error| fs("open").into_error(error))?
			|| &prefix[..4] != MAGIC
		{
			return Err(corrupt("not a BORG column block"));
		}
		let version = u16::from_le_bytes([prefix[4], prefix[5]]);
		if version != VERSION {
			return Err(StoreColumnError::PersistVersionUnsupported {
				version,
			}
			.into());
		}
		let header_len = u32::from_le_bytes([prefix[6], prefix[7], prefix[8], prefix[9]]);
		let header_end = PREFIX as u64 + header_len as u64;
		if header_end > len {
			return Err(corrupt("header runs past the end of the block"));
		}
		let mut header = vec![0u8; header_len as usize];
		if !read_exact(&file, PREFIX as u64, &mut header).map_err(|error| fs("open").into_error(error))? {
			return Err(corrupt("header runs past the end of the block"));
		}
		let header: BlockFileHeader =
			from_bytes(&header).map_err(|err| StoreColumnError::PersistDeserialize {
				reason: err.to_string(),
			})?;
		let align = header.align as u64;
		if !align.is_power_of_two() {
			return Err(corrupt("alignment is not a power of two"));
		}
		let data_start = header_end.next_multiple_of(align);
		if data_start > len {
			return Err(corrupt("padding runs past the end of the block"));
		}
		for column in &header.columns {
			for chunk in &column.chunks {
				let end = data_start
					.checked_add(chunk.offset)
					.and_then(|start| start.checked_add(chunk.len));
				if !end.is_some_and(|end| end <= len) {
					return Err(corrupt("chunk runs past the end of the block"));
				}
			}
		}
		Ok(Self {
			file,
			header,
			data_start,
			session,
			positions: OnceLock::new(),
		})
	}

	pub fn block_encoding(&self) -> Option<&BlockEncodingHeader> {
		self.header.block_encoding.as_ref()
	}

	pub fn rows(&self) -> usize {
		self.header
			.columns
			.first()
			.map_or(0, |column| column.chunks.iter().map(|chunk| chunk.rows as usize).sum())
	}

	pub fn chunk_start(&self, row: usize) -> usize {
		let mut first_row = 0usize;
		for chunk in self.header.columns.first().map_or(&[][..], |column| column.chunks.as_slice()) {
			let end = first_row + chunk.rows as usize;
			if row < end {
				return first_row;
			}
			first_row = end;
		}
		first_row
	}

	pub fn find_chunk_stats(&self, column: &str) -> Option<Vec<ChunkStats<'_>>> {
		let positions = self.positions.get_or_init(|| {
			let columns = self.header.columns.iter().enumerate();
			columns.rev().map(|(index, stored)| (stored.name.clone(), index)).collect()
		});
		let column = &self.header.columns[*positions.get(column)?];
		let mut first_row = 0usize;
		let mut stats = Vec::with_capacity(column.chunks.len());
		for chunk in &column.chunks {
			let end = first_row + chunk.rows as usize;
			stats.push(ChunkStats {
				rows: first_row..end,
				range: chunk.range.as_ref(),
			});
			first_row = end;
		}
		Some(stats)
	}

	pub fn read(&self, columns: Option<&[&str]>) -> Result<BlockData, ValueError> {
		self.read_rows(columns, 0..self.rows())
	}

	pub fn read_rows(&self, columns: Option<&[&str]>, rows: Range<usize>) -> Result<BlockData, ValueError> {
		let reads = self.plan_rows(columns, rows.clone())?;
		let mut fetched = Vec::with_capacity(reads.len());
		for read in reads {
			let bytes = self.fetch(&read)?;
			fetched.push((read, bytes));
		}
		self.load_rows(columns, rows, fetched)
	}

	pub fn plan_rows(&self, columns: Option<&[&str]>, rows: Range<usize>) -> Result<Vec<ChunkRead>, ValueError> {
		let selected = self.select(columns)?;
		if rows.start > rows.end || rows.end > self.rows() {
			return Err(corrupt("row range runs past the end of the block"));
		}
		let whole = rows.start == 0 && rows.end == self.rows();
		let mut reads = Vec::new();
		for column in selected {
			let mut first_row = 0usize;
			for (chunk, stored) in self.header.columns[column].chunks.iter().enumerate() {
				let end = first_row + stored.rows as usize;
				if whole || (first_row < rows.end && end > rows.start) {
					reads.push(ChunkRead {
						column,
						chunk,
						offset: self.data_start + stored.offset,
						len: stored.len,
						first_row,
						rows: stored.rows as usize,
					});
				}
				first_row = end;
			}
		}
		Ok(reads)
	}

	pub fn aligned(&self, bytes: ByteBuffer) -> ByteBuffer {
		bytes.aligned(Alignment::new(self.header.align as usize))
	}

	pub fn load_rows(
		&self,
		columns: Option<&[&str]>,
		rows: Range<usize>,
		fetched: Vec<(ChunkRead, ByteBuffer)>,
	) -> Result<BlockData, ValueError> {
		let mut fetched: HashMap<(usize, usize), (ChunkRead, ByteBuffer)> =
			fetched.into_iter().map(|(read, bytes)| ((read.column, read.chunk), (read, bytes))).collect();
		let read_ctx = ReadContext::new(self.header.encodings.iter().map(|id| Id::new(id)).collect::<Vec<_>>());
		let selected = self.select(columns)?;
		let mut schema = Vec::with_capacity(selected.len());
		let mut out = Vec::with_capacity(selected.len());
		for column in &selected {
			let column = &self.header.columns[*column];
			self.check_dtype(column)?;
			schema.push((column.name.clone(), column.ty.clone(), column.nullable));
			out.push(ColumnChunks::new(
				column.ty.clone(),
				column.nullable,
				column.field_type.clone(),
				Vec::new(),
			));
		}
		for read in self.plan_rows(columns, rows.clone())? {
			let (fetched_read, bytes) = fetched
				.remove(&(read.column, read.chunk))
				.ok_or_else(|| corrupt("a planned chunk was not fetched"))?;
			if fetched_read != read || bytes.len() as u64 != read.len {
				return Err(corrupt("a fetched chunk differs from its plan"));
			}
			let column = &self.header.columns[read.column];
			let stored = DType::from_flatbuffer(FlatBuffer::copy_from(&column.dtype), &self.session)
				.map_err(|error| vortex("persist").into_error(error))?;
			let serialized = SerializedArray::try_from(bytes)
				.map_err(|error| vortex("persist").into_error(error))?;
			let array = serialized
				.decode(&stored, read.rows, &read_ctx, &self.session)
				.map_err(|error| vortex("persist").into_error(error))?;
			let start = rows.start.max(read.first_row).min(read.first_row + read.rows) - read.first_row;
			let end = rows.end.min(read.first_row + read.rows).max(read.first_row) - read.first_row;
			let array = match (start, end) {
				(0, end) if end == read.rows => array,
				(start, end) => {
					array.slice(start..end).map_err(|error| vortex("persist").into_error(error))?
				}
			};
			let position = selected
				.binary_search(&read.column)
				.map_err(|_| corrupt("a planned chunk belongs to an unselected column"))?;
			out[position].chunks.push(array);
		}
		if !fetched.is_empty() {
			return Err(corrupt("a fetched chunk was never planned"));
		}
		Ok(BlockData::new(Arc::new(schema), out).with_block_encoding(self.header.block_encoding.clone()))
	}

	pub fn fetch(&self, read: &ChunkRead) -> Result<ByteBuffer, ValueError> {
		let mut buffer =
			ByteBufferMut::zeroed_aligned(read.len as usize, Alignment::new(self.header.align as usize));
		if !read_exact(&self.file, read.offset, buffer.as_mut_slice())
			.map_err(|error| fs("read").into_error(error))?
		{
			return Err(corrupt("chunk runs past the end of the block"));
		}
		Ok(buffer.freeze())
	}

	fn select(&self, columns: Option<&[&str]>) -> Result<Vec<usize>, ValueError> {
		let stored = NameLookup::new(self.header.columns.iter().map(|column| column.name.as_str()));
		let wanted = columns.map(|names| NameLookup::new(names.iter().copied()));
		if let Some(names) = columns
			&& let Some(missing) = names.iter().find(|name| !stored.contains(name))
		{
			return Err(StoreColumnError::ColumnNotInSchema {
				operation: "read",
				name: missing.to_string(),
			}
			.into());
		}
		Ok(self.header
			.columns
			.iter()
			.enumerate()
			.filter(|(_, column)| wanted.as_ref().is_none_or(|names| names.contains(&column.name)))
			.map(|(index, _)| index)
			.collect())
	}

	fn check_dtype(&self, column: &BorgColumn) -> Result<(), ValueError> {
		let stored = DType::from_flatbuffer(FlatBuffer::copy_from(&column.dtype), &self.session)
			.map_err(|error| vortex("persist").into_error(error))?;
		let expected = expected_dtype(&column.field_type);
		if stored != expected {
			return Err(StoreColumnError::DTypeMismatch {
				column: column.name.clone(),
				stored: stored.to_string(),
				expected: expected.to_string(),
			}
			.into());
		}
		Ok(())
	}
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChunkStats<'a> {
	pub rows: Range<usize>,
	pub range: Option<&'a ValueRange>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkRead {
	pub column: usize,
	pub chunk: usize,
	pub offset: u64,
	pub len: u64,
	pub first_row: usize,
	pub rows: usize,
}

fn expected_dtype(field_type: &FieldType) -> DType {
	dtype_of(field_type, nullable(field_type))
}

fn align_up(offset: usize, align: usize) -> usize {
	offset.div_ceil(align) * align
}

fn read_exact<R: Pread>(file: &R, mut offset: u64, buf: &mut [u8]) -> Result<bool, FsError> {
	let mut read = 0;
	while read < buf.len() {
		let n = file.pread(offset, &mut buf[read..])?;
		if n == 0 {
			return Ok(false);
		}
		read += n;
		offset += n as u64;
	}
	Ok(true)
}

pub(crate) fn write_all<W: Pwrite>(file: &W, path: &Path, mut offset: u64, buf: &[u8]) -> Result<(), FsError> {
	let mut written = 0;
	while written < buf.len() {
		let n = file.pwrite(offset, &buf[written..])?;
		if n == 0 {
			return Err(FsError::Io {
				path: path.to_path_buf(),
				message: format!("write made no progress at offset {offset}"),
			});
		}
		written += n;
		offset += n as u64;
	}
	Ok(())
}

fn corrupt(reason: &str) -> ValueError {
	StoreColumnError::PersistDeserialize {
		reason: reason.to_string(),
	}
	.into()
}

#[cfg(test)]
mod tests;
