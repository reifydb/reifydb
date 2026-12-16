// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::value_type::{ValueType, field::FieldType},
};
use vortex_array::{
	ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute, aggregate_fn::fns::is_constant::is_constant,
	arrays::ConstantArray,
};
#[cfg(feature = "pco")]
use vortex_btrblocks::schemes::{float::PcoScheme as FloatPcoScheme, integer::PcoScheme as IntegerPcoScheme};
use vortex_btrblocks::{BtrBlocksCompressor, BtrBlocksCompressorBuilder};
use vortex_session::VortexSession;

use crate::{
	block::{ColumnChunks, chunk_ranges},
	error::vortex,
	native::nullable,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompressionProfile {
	#[default]
	Default,
	#[cfg(feature = "pco")]
	Compact,
}

#[derive(Clone)]
pub struct Compressor {
	session: VortexSession,
	compressor: BtrBlocksCompressor,
}

impl Compressor {
	pub fn new(session: VortexSession) -> Self {
		Self::with_profile(session, CompressionProfile::Default)
	}

	pub fn with_profile(session: VortexSession, profile: CompressionProfile) -> Self {
		let builder = BtrBlocksCompressorBuilder::default();
		let builder = match profile {
			CompressionProfile::Default => builder,
			#[cfg(feature = "pco")]
			CompressionProfile::Compact => builder.with_new_scheme(&IntegerPcoScheme).with_new_scheme(&FloatPcoScheme),
		};
		Self {
			session,
			compressor: builder.build(),
		}
	}

	pub fn session(&self) -> &VortexSession {
		&self.session
	}

	pub fn compress(
		&self,
		ty: ValueType,
		field_type: FieldType,
		array: ArrayRef,
	) -> Result<ColumnChunks, ValueError> {
		let ranges = chunk_ranges(array.len());
		let mut chunks = Vec::with_capacity(ranges.len());
		for rows in ranges {
			let chunk = match rows.len() == array.len() {
				true => array.clone(),
				false => array.slice(rows).map_err(|error| vortex("compress").into_error(error))?,
			};
			chunks.push(self.compress_chunk(chunk)?);
		}
		Ok(ColumnChunks::new(ty, nullable(&field_type), field_type, chunks))
	}

	fn compress_chunk(&self, array: ArrayRef) -> Result<ArrayRef, ValueError> {
		let mut ctx = self.session.create_execution_ctx();
		let nones = array.invalid_count(&mut ctx).map_err(|error| vortex("compress").into_error(error))?;
		match constant(&array, nones, &mut ctx)? {
			Some(folded) => Ok(folded),
			None => self
				.compressor
				.compress(&array, &mut ctx)
				.map_err(|error| vortex("compress").into_error(error)),
		}
	}
}

fn constant(array: &ArrayRef, nones: usize, ctx: &mut ExecutionCtx) -> Result<Option<ArrayRef>, ValueError> {
	if array.len() < 2
		|| nones > 0 || !is_constant(array, ctx).map_err(|error| vortex("constant").into_error(error))?
	{
		return Ok(None);
	}
	let value = array.execute_scalar(0, ctx).map_err(|error| vortex("constant").into_error(error))?;
	Ok(Some(ConstantArray::new(value, array.len()).into_array()))
}
