// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::take;

use reifydb::{
	arrow_array::{Array, ArrayRef},
	arrow_schema::FieldRef,
	core::value::column::{
		factory::blob,
		view::group_by::{GroupId, GroupRows, GroupSlots},
	},
	routine::abi::{
		Accumulator, Arity, Function, FunctionKind, LiteralArgument, LiteralKind, Prepared, Routine,
		RoutineInfo, broadcast::row_of, context::FunctionContext, error::RoutineError,
		literal_arguments::LiteralArguments,
	},
	value::{
		fragment::Fragment,
		value::{
			Value,
			blob::Blob,
			column_view::{ColumnView, ViewData},
			value_type::ValueType,
		},
	},
};

use crate::{TILE, TILE_BYTES, decode_tile, render_png, shrink, tile_routine::failed};

pub(crate) struct PngRoutine {
	pub(crate) info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for PngRoutine {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Blob
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		_args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		Err(failed(ctx, "canvas::png is an aggregate, use it inside aggregate { }".to_string()))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		Err(failed(ctx, "canvas::png is an aggregate, use it inside aggregate { }".to_string()))
	}
}

impl Function for PngRoutine {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}

	fn prepare_value(
		&self,
		_ctx: &mut FunctionContext<'_>,
		_constants: &[Option<&Value>],
	) -> Result<Option<Prepared>, RoutineError> {
		Ok(None)
	}

	fn execute_prepared_value(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[Value],
		_prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		self.execute_value(ctx, args)
	}

	fn literal_arguments_max(&self) -> LiteralArguments {
		LiteralArguments::new(1)
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		let [literal] = literals else {
			return Err(failed(
				ctx,
				"canvas::png takes a scale: canvas::png(canvas::pack(tile, pixels), 4)".to_string(),
			));
		};
		let scale = match literal.kind {
			LiteralKind::Number => literal.fragment.text().parse::<usize>().ok(),
			_ => None,
		}
		.filter(|scale| *scale >= 1 && TILE % scale == 0)
		.ok_or_else(|| {
			failed(ctx, format!("scale {} must be one of 1, 2, 4, 8, 16, 32, 64", literal.fragment.text()))
		})?;
		Ok(Some(Box::new(PngAccumulator {
			fragment: ctx.fragment.clone(),
			scale,
			tiles: GroupSlots::new(),
		})))
	}
}

struct PngAccumulator {
	fragment: Fragment,
	scale: usize,
	tiles: GroupSlots<Vec<(u16, Vec<u8>)>>,
}

impl PngAccumulator {
	fn failed(&self, reason: String) -> RoutineError {
		RoutineError::FunctionExecutionFailed {
			function: self.fragment.clone(),
			reason,
		}
	}
}

impl Accumulator for PngAccumulator {
	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let view = ColumnView::try_from(&args[0])?;
		let ViewData::Blob {
			container,
			..
		} = &view.data
		else {
			return Err(self.failed(format!(
				"canvas::png expects canvas::pack(tile, pixels), got {:?}",
				view.get_type()
			)));
		};
		for &(group, ref indices) in groups.iter() {
			let mut decoded = Vec::with_capacity(indices.len());
			for &i in indices {
				let packed = container.value(row_of(container.len(), i));
				if packed.len() < 2 {
					return Err(self
						.failed(format!("packed tile of {} bytes has no key", packed.len())));
				}
				let key = u16::from_le_bytes([packed[0], packed[1]]);
				let pixels = shrink(
					decode_tile(&packed[2..]).map_err(|reason| self.failed(reason))?,
					self.scale,
				);
				decoded.push((key, pixels));
			}
			self.tiles.or_insert(group, Vec::new()).extend(decoded);
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let mut keys = Vec::with_capacity(self.tiles.len());
		let mut pngs = Vec::with_capacity(self.tiles.len());
		for (group, tiles) in take(&mut self.tiles) {
			keys.push(group);
			pngs.push(Blob::new(render_png(&tiles, self.scale).map_err(|reason| self.failed(reason))?));
		}
		Ok((keys, blob(self.kind_name(), pngs)))
	}

	fn heap_size(&self) -> usize {
		self.tiles.len() * TILE_BYTES
	}

	fn kind_name(&self) -> &'static str {
		"canvas::png"
	}

	fn update_value(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let packed: &[u8] = match &args[0] {
			Value::Blob(packed) => packed.as_bytes(),
			Value::None {
				inner: ValueType::Blob,
			} => &[],
			other => {
				return Err(self.failed(format!(
					"canvas::png expects canvas::pack(tile, pixels), got {:?}",
					other.get_type()
				)));
			}
		};
		if packed.len() < 2 {
			return Err(self.failed(format!("packed tile of {} bytes has no key", packed.len())));
		}
		let key = u16::from_le_bytes([packed[0], packed[1]]);
		let pixels = shrink(decode_tile(&packed[2..]).map_err(|reason| self.failed(reason))?, self.scale);
		self.tiles.or_insert(gid, Vec::new()).push((key, pixels));
		Ok(())
	}

	fn finalize_value(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let mut pngs = Vec::with_capacity(self.tiles.len());
		for (group, tiles) in take(&mut self.tiles) {
			let png = render_png(&tiles, self.scale).map_err(|reason| self.failed(reason))?;
			pngs.push((group, Value::Blob(Blob::new(png))));
		}
		Ok((ValueType::Blob, pngs))
	}
}
