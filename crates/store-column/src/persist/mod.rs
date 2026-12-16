// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use postcard::{from_bytes, to_stdvec};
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
use vortex_buffer::{Alignment, ByteBufferMut};
use vortex_flatbuffers::{FlatBuffer, WriteFlatBufferExt};
use vortex_session::{
	VortexSession,
	registry::{Id, ReadContext},
};

use crate::{
	block::{BlockData, BlockEncodingHeader, ColumnChunks},
	error::{StoreColumnError, fs, vortex},
	native::{dtype_of, nullable},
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
			chunks.push((parts, chunk.len()));
		}
		serialized.push((dtype, chunks));
	}
	let mut body: Vec<u8> = Vec::new();
	let mut columns = Vec::with_capacity(data.columns.len());
	for (((name, ty, nullable), column), (dtype, chunks)) in data.schema.iter().zip(&data.columns).zip(serialized) {
		let mut borg_chunks = Vec::with_capacity(chunks.len());
		for (parts, rows) in chunks {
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
		})
	}

	pub fn read(&self, columns: Option<&[&str]>) -> Result<BlockData, ValueError> {
		if let Some(names) = columns
			&& let Some(missing) = names
				.iter()
				.find(|name| !self.header.columns.iter().any(|column| column.name == **name))
		{
			return Err(StoreColumnError::ColumnNotInSchema {
				operation: "read",
				name: missing.to_string(),
			}
			.into());
		}
		let alignment = Alignment::new(self.header.align as usize);
		let read_ctx = ReadContext::new(self.header.encodings.iter().map(|id| Id::new(id)).collect::<Vec<_>>());
		let mut schema = Vec::new();
		let mut out = Vec::new();
		for column in &self.header.columns {
			if columns.is_some_and(|names| !names.contains(&column.name.as_str())) {
				continue;
			}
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
			let mut chunks = Vec::with_capacity(column.chunks.len());
			for chunk in &column.chunks {
				let mut buffer = ByteBufferMut::zeroed_aligned(chunk.len as usize, alignment);
				if !read_exact(&self.file, self.data_start + chunk.offset, buffer.as_mut_slice())
					.map_err(|error| fs("read").into_error(error))?
				{
					return Err(corrupt("chunk runs past the end of the block"));
				}
				let serialized = SerializedArray::try_from(buffer.freeze())
					.map_err(|error| vortex("persist").into_error(error))?;
				chunks.push(serialized
					.decode(&stored, chunk.rows as usize, &read_ctx, &self.session)
					.map_err(|error| vortex("persist").into_error(error))?);
			}
			schema.push((column.name.clone(), column.ty.clone(), column.nullable));
			out.push(ColumnChunks::new(
				column.ty.clone(),
				column.nullable,
				column.field_type.clone(),
				chunks,
			));
		}
		Ok(BlockData::new(Arc::new(schema), out).with_block_encoding(self.header.block_encoding.clone()))
	}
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
