// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::operation::join_key_unkeyable,
	expression::Expression,
	interface::change::ChangeOrigin,
	internal_err,
	key::{
		operator::keyspace::join::JoinRowMappingKey,
		typed::direction::{Asc, Desc},
	},
	row::JoinPick,
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	util::hash::Hash128,
	value::{Value, row_number::RowNumber, value_type::ValueType},
};
use tracing::instrument;

use crate::operator::{
	HostOperator,
	host::HostContext,
	join::{
		Emitted, Identity,
		column::JoinedRowsBuilder,
		operator::{JOIN_MAPPING_TAG, JoinOperator, UNMATCHED_RIGHT},
		published::PublishedLedger,
		rows::{KeyRead, SideRows, access_column_name, decode_side, key_hashes, resolve_column},
		state::JoinSide,
	},
};

impl JoinOperator {
	pub(crate) fn published_ledger(&self) -> PublishedLedger {
		PublishedLedger::new()
	}

	fn bind_keys(&self, layout: &RowLayout, side: JoinSide) -> Result<Vec<KeyRead>, ValueError> {
		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement: &self.statement,
			identity: self.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		self.exprs_of(side)
			.iter()
			.map(|expression: &Expression| {
				Ok(match access_column_name(expression) {
					Some(name) => KeyRead::Column(
						name.to_string(),
						resolve_column(layout, name)
							.map(|column| (column.slot, column.field_type.clone())),
					),
					None => KeyRead::Expr(RowExpr::bind(expression, layout, &session)?),
				})
			})
			.collect()
	}

	#[instrument(name = "flow::operator::join::compute_keys", level = "trace", skip_all, fields(rows = rows.num_rows()))]
	pub(crate) fn compute_join_keys(
		&self,
		rows: &SideRows,
		side: JoinSide,
	) -> Result<Vec<Option<Hash128>>, ValueError> {
		let row_count = rows.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}
		let reads = {
			let mut bound = self.bound.borrow_mut();
			match bound.iter().find(|(known_side, known, _)| *known_side == side && known == rows.layout())
			{
				Some((_, _, reads)) => reads.clone(),
				None => {
					let reads = Arc::new(self.bind_keys(rows.layout(), side)?);
					bound.push((side, rows.layout().clone(), reads.clone()));
					reads
				}
			}
		};
		let mut keys: Vec<Vec<Value>> = Vec::with_capacity(reads.len());
		for read in reads.iter() {
			let (name, value_type, values) = match read {
				KeyRead::Column(name, Some((slot, field_type))) => (
					name.clone(),
					field_type.value_type.clone().unwrap_or(ValueType::Any),
					rows.rows().iter().map(|row| row.value(*slot)).collect::<Vec<_>>(),
				),
				KeyRead::Column(name, None) => {
					(name.clone(), ValueType::Any, vec![Value::none(); row_count])
				}
				KeyRead::Expr(expr) => (
					expr.name().to_string(),
					expr.field_type()?.value_type.unwrap_or(ValueType::Any),
					rows.rows()
						.iter()
						.map(|row| expr.eval(row, &self.statement))
						.collect::<Result<Vec<_>, ValueError>>()?,
				),
			};
			let unkeyable =
				|value_type: &ValueType| matches!(value_type.inner_type(), ValueType::Digest { .. });
			if unkeyable(&value_type) {
				return Err(error!(join_key_unkeyable(Fragment::internal(&name), value_type)));
			}
			if *value_type.inner_type() == ValueType::Any
				&& let Some(value) = values.iter().find(|value| unkeyable(&value.get_type()))
			{
				return Err(error!(join_key_unkeyable(Fragment::internal(&name), value.get_type())));
			}
			keys.push(values);
		}
		key_hashes(&keys, row_count)
	}

	pub(crate) fn unmatched_left_columns(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_row_number = left.row_numbers()?[left_idx];

		let (row_numbers, fresh, existing) =
			self.identities(host, &[Self::unmatched_left_key(left_row_number)], identity)?;
		if fresh.is_empty() && existing.is_empty() {
			return Ok(Emitted::empty());
		}

		let built = self.builder(left, None)?.unmatched_left(&row_numbers[..1], left, &[left_idx])?;
		Self::split(built, &fresh, &existing)
	}

	fn identities(
		&self,
		host: &mut dyn HostContext,
		keys: &[JoinRowMappingKey],
		identity: Identity<'_>,
	) -> Result<(Vec<RowNumber>, Vec<usize>, Vec<usize>), ValueError> {
		match identity {
			Identity::Carried(supplied) => {
				let (fresh, existing) = (0..keys.len()).partition(|index| supplied[*index].1);
				Ok((supplied.iter().map(|(number, _)| *number).collect(), fresh, existing))
			}
			Identity::Mint => {
				let minted = host.get_or_create_join_row_numbers(keys)?;
				let (fresh, existing) = (0..keys.len()).partition(|index| minted[*index].1);
				Ok((minted.iter().map(|(number, _)| *number).collect(), fresh, existing))
			}
			Identity::Existing | Identity::Consume => {
				let resolved = host.get_join_row_numbers(keys)?;
				let existing: Vec<usize> = resolved
					.iter()
					.enumerate()
					.filter_map(|(index, number)| number.map(|_| index))
					.collect();
				if identity == Identity::Consume {
					let consumed: Vec<JoinRowMappingKey> =
						existing.iter().map(|index| keys[*index]).collect();
					host.remove_join_row_numbers(&consumed)?;
				}
				Ok((
					resolved.into_iter().map(|number| number.unwrap_or(RowNumber(0))).collect(),
					Vec::new(),
					existing,
				))
			}
		}
	}

	fn split(built: Vec<Row>, fresh: &[usize], existing: &[usize]) -> Result<Emitted, ValueError> {
		Ok(Emitted {
			fresh: JoinedRowsBuilder::retain_rows(&built, fresh),
			existing: JoinedRowsBuilder::retain_rows(&built, existing),
		})
	}

	pub(crate) fn builder(
		&self,
		left: &SideRows,
		right: Option<&SideRows>,
	) -> Result<Arc<JoinedRowsBuilder>, ValueError> {
		self.columns.builder(
			|| match self.output_layout()? {
				Some(layout) => Ok(layout),
				None => internal_err!("join {} has no output layout", self.operator.0),
			},
			left.layout(),
			right.map(SideRows::layout),
		)
	}

	pub(crate) fn unmatched_left_columns_batch(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_indices: &[usize],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}

		let left_numbers = left.row_numbers()?;
		let composite_keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let built = self.builder(left, None)?.unmatched_left(&row_numbers, left, left_indices)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn cleanup_left_row_joins(
		&self,
		host: &mut dyn HostContext,
		left_number: u64,
	) -> Result<(), ValueError> {
		host.remove_join_row_numbers_for_left(JOIN_MAPPING_TAG, left_number)
	}

	pub(crate) fn make_composite_key(left_num: RowNumber, right_num: RowNumber) -> JoinRowMappingKey {
		JoinRowMappingKey {
			tag: Asc(JOIN_MAPPING_TAG),
			left: Desc(left_num.0),
			right: Desc(right_num.0),
		}
	}

	pub(crate) fn unmatched_left_key(left_num: RowNumber) -> JoinRowMappingKey {
		JoinRowMappingKey {
			tag: Asc(JOIN_MAPPING_TAG),
			left: Desc(left_num.0),
			right: Desc(UNMATCHED_RIGHT),
		}
	}

	pub(crate) fn join_columns_one_to_many(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_idx: usize,
		right: &SideRows,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let right_count = right.num_rows();
		if right_count == 0 {
			return Ok(Emitted::empty());
		}

		let left_row_number = left.row_numbers()?[left_idx];
		let right_numbers = right.row_numbers()?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..right_count)
			.map(|right_idx| {
				let right_row_number = right_numbers[right_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let built = self.builder(left, Some(right))?.join_one_to_many(&row_numbers, left, left_idx, right)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_many_to_one(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		right: &SideRows,
		right_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_count = left.num_rows();
		if left_count == 0 {
			return Ok(Emitted::empty());
		}

		let right_row_number = right.row_numbers()?[right_idx];
		let left_numbers = left.row_numbers()?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..left_count)
			.map(|left_idx| {
				let left_row_number = left_numbers[left_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let built = self.builder(left, Some(right))?.join_many_to_one(&row_numbers, left, right, right_idx)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_cartesian(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_indices: &[usize],
		right: &SideRows,
		right_indices: &[usize],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_count = left_indices.len();
		let right_count = right_indices.len();
		if left_count == 0 || right_count == 0 {
			return Ok(Emitted::empty());
		}

		let total_results = left_count * right_count;
		let mut composite_keys = Vec::with_capacity(total_results);

		let left_numbers = left.row_numbers()?;
		let right_numbers = right.row_numbers()?;
		for &left_idx in left_indices {
			let left_row_number = left_numbers[left_idx];
			for &right_idx in right_indices {
				let right_row_number = right_numbers[right_idx];
				composite_keys.push(Self::make_composite_key(left_row_number, right_row_number));
			}
		}

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let built = self.builder(left, Some(right))?.join_cartesian(
			&row_numbers,
			left,
			left_indices,
			right,
			right_indices,
		)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn pick(&self) -> &JoinPick {
		self.pick.as_ref().expect("a latest strategy runs only when the join carries a pick")
	}

	pub(crate) fn join_left_with_slot(
		&self,
		left: &SideRows,
		left_indices: &[usize],
		slot: &SideRows,
		row_numbers: &[RowNumber],
	) -> Result<Vec<Row>, ValueError> {
		self.builder(left, Some(slot))?.join_cartesian(row_numbers, left, left_indices, slot, &[0])
	}

	pub(crate) fn unmatched_left_latest(
		&self,
		left: &SideRows,
		left_indices: &[usize],
		row_numbers: &[RowNumber],
	) -> Result<Vec<Row>, ValueError> {
		self.builder(left, None)?.unmatched_left(row_numbers, left, left_indices)
	}

	pub(crate) fn latest_columns_slots(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_indices: &[usize],
		slots: &SideRows,
		slot_of_row: &[Option<usize>],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = left.row_numbers()?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built = match slot_of_row.iter().any(Option::is_some) {
			true => self.builder(left, Some(slots))?.join_slots(
				&row_numbers,
				left,
				left_indices,
				slots,
				slot_of_row,
			)?,
			false => self.builder(left, None)?.unmatched_left(&row_numbers, left, left_indices)?,
		};
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn latest_columns(
		&self,
		host: &mut dyn HostContext,
		left: &SideRows,
		left_indices: &[usize],
		slot: Option<&SideRows>,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = left.row_numbers()?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built = match slot {
			Some(slot) => self.builder(left, Some(slot))?.join_cartesian(
				&row_numbers,
				left,
				left_indices,
				slot,
				&[0],
			)?,
			None => self.builder(left, None)?.unmatched_left(&row_numbers, left, left_indices)?,
		};
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn entry(
		&self,
		host: &mut dyn HostContext,
		side: JoinSide,
		rows: Arc<[Row]>,
	) -> Result<SideRows, ValueError> {
		let (layout, kept) = match side {
			JoinSide::Left => (self.left_layout.as_ref(), &self.left_kept),
			JoinSide::Right => (self.right_layout.as_ref(), &self.right_kept),
		};
		let Some(layout) = layout else {
			return internal_err!("join {} has no input layout for its {:?} side", self.operator.0, side);
		};
		decode_side(host, layout, rows, kept)
	}

	pub(crate) fn determine_side_from_origin(&self, origin: &ChangeOrigin) -> Option<JoinSide> {
		match origin {
			ChangeOrigin::Flow(from_node) => {
				if *from_node == self.left_node {
					Some(JoinSide::Left)
				} else if *from_node == self.right_node {
					Some(JoinSide::Right)
				} else {
					None
				}
			}
			_ => None,
		}
	}
}
