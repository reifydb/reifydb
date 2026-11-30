// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use reifydb_value::{error::ValueError, value::Value};
use vortex_array::{
	IntoArray, VortexSessionExecute, arrays::ConstantArray, builtins::ArrayBuiltins,
	scalar_fn::fns::operators::Operator,
};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::{
	block::{BlockData, ColumnChunks},
	error::{StoreColumnError, vortex},
	scalar::to_scalar,
	selection::Selection,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColRef(pub String);

impl From<&str> for ColRef {
	fn from(s: &str) -> Self {
		Self(s.to_string())
	}
}

impl From<String> for ColRef {
	fn from(s: String) -> Self {
		Self(s)
	}
}

#[derive(Clone, Debug)]
pub enum Predicate {
	Eq(ColRef, Value),
	Ne(ColRef, Value),
	Lt(ColRef, Value),
	LtEq(ColRef, Value),
	Gt(ColRef, Value),
	GtEq(ColRef, Value),
	In(ColRef, Vec<Value>),
	IsNone(ColRef),
	IsNotNone(ColRef),
	And(Vec<Predicate>),
	Or(Vec<Predicate>),
	Not(Box<Predicate>),
}

pub fn evaluate(data: &BlockData, predicate: &Predicate, session: &VortexSession) -> Result<Selection, ValueError> {
	let len = data.len();
	let mask = evaluate_mask(data, predicate, len, session)?;
	Ok(mask_to_selection(mask))
}

fn evaluate_mask(
	data: &BlockData,
	predicate: &Predicate,
	len: usize,
	session: &VortexSession,
) -> Result<BooleanBuffer, ValueError> {
	match predicate {
		Predicate::Eq(col, v) => compare_mask(data, col, v, Operator::Eq, session),
		Predicate::Ne(col, v) => compare_mask(data, col, v, Operator::NotEq, session),
		Predicate::Lt(col, v) => compare_mask(data, col, v, Operator::Lt, session),
		Predicate::LtEq(col, v) => compare_mask(data, col, v, Operator::Lte, session),
		Predicate::Gt(col, v) => compare_mask(data, col, v, Operator::Gt, session),
		Predicate::GtEq(col, v) => compare_mask(data, col, v, Operator::Gte, session),
		Predicate::In(col, values) => {
			let mut acc = BooleanBuffer::new_unset(len);
			for v in values {
				acc = &acc | &compare_mask(data, col, v, Operator::Eq, session)?;
			}
			Ok(acc)
		}
		Predicate::IsNone(col) => is_none_mask(column(data, col)?, session),
		Predicate::IsNotNone(col) => Ok(!&is_none_mask(column(data, col)?, session)?),
		Predicate::And(clauses) => {
			let mut acc = BooleanBuffer::new_set(len);
			for c in clauses {
				acc = &acc & &evaluate_mask(data, c, len, session)?;
			}
			Ok(acc)
		}
		Predicate::Or(clauses) => {
			let mut acc = BooleanBuffer::new_unset(len);
			for c in clauses {
				acc = &acc | &evaluate_mask(data, c, len, session)?;
			}
			Ok(acc)
		}
		Predicate::Not(inner) => Ok(!&evaluate_mask(data, inner, len, session)?),
	}
}

fn compare_mask(
	data: &BlockData,
	col: &ColRef,
	rhs: &Value,
	op: Operator,
	session: &VortexSession,
) -> Result<BooleanBuffer, ValueError> {
	let ch = column(data, col)?;
	if ch.chunks.is_empty() {
		return Ok(BooleanBuffer::new_unset(0));
	}
	let scalar = to_scalar(session, &col.0, ch, rhs)?;
	let mut ctx = session.create_execution_ctx();
	let mut mask = BooleanBufferBuilder::new(ch.len());
	for chunk in &ch.chunks {
		let rhs = ConstantArray::new(scalar.clone(), chunk.len()).into_array();
		let compared = chunk.binary(rhs, op).map_err(vortex("predicate"))?;
		let matched: Mask = compared.null_as_false().execute(&mut ctx).map_err(vortex("predicate"))?;
		mask.append_buffer(&to_bits(&matched));
	}
	Ok(mask.finish())
}

fn is_none_mask(ch: &ColumnChunks, session: &VortexSession) -> Result<BooleanBuffer, ValueError> {
	let mut ctx = session.create_execution_ctx();
	let mut mask = BooleanBufferBuilder::new(ch.len());
	for chunk in &ch.chunks {
		let nones: Mask =
			chunk.is_null().map_err(vortex("predicate"))?.execute(&mut ctx).map_err(vortex("predicate"))?;
		mask.append_buffer(&to_bits(&nones));
	}
	Ok(mask.finish())
}

fn to_bits(mask: &Mask) -> BooleanBuffer {
	BooleanBuffer::from(mask.to_bit_buffer())
}

fn column<'a>(data: &'a BlockData, col: &ColRef) -> Result<&'a ColumnChunks, ValueError> {
	data.column_by_name(&col.0).map(|(_, ch)| ch).ok_or_else(|| {
		StoreColumnError::ColumnNotInSchema {
			operation: "predicate::evaluate",
			name: col.0.clone(),
		}
		.into()
	})
}

fn mask_to_selection(mask: BooleanBuffer) -> Selection {
	let kept = mask.count_set_bits();
	if kept == 0 {
		Selection::None_
	} else if kept == mask.len() {
		Selection::All
	} else {
		Selection::Mask(mask)
	}
}

#[cfg(test)]
mod tests;
