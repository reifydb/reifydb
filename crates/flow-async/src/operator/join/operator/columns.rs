// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	error::diagnostic::operation::join_key_unkeyable,
	interface::change::ChangeOrigin,
	key::{
		operator::keyspace::join::JoinRowMappingKey,
		typed::direction::{Asc, Desc},
	},
	row::JoinPick,
	value::{
		batch::empty_batch,
		column::{factory::none, key::value_key_hashes},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_flow::operator::source::decode_dictionary_columns_except;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	util::hash::Hash128,
	value::{
		column_view::ColumnView,
		row_number::RowNumber,
		system_columns::{require_row_numbers, resolve_column},
		value_type::ValueType,
	},
};
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{
		Emitted, Identity,
		column::JoinedColumnsBuilder,
		operator::{JOIN_MAPPING_TAG, JoinOperator, UNMATCHED_RIGHT},
		published::PublishedLedger,
		state::JoinSide,
	},
};

impl JoinOperator {
	pub(crate) fn published_ledger(&self) -> PublishedLedger {
		PublishedLedger::new()
	}

	#[instrument(name = "flow::operator::join::compute_keys", level = "trace", skip_all, fields(rows = columns.num_rows()))]
	pub(crate) fn compute_join_keys(
		&self,
		columns: &RecordBatch,
		lowered_exprs: &[ResolvedExpr],
	) -> Result<Vec<Option<Hash128>>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}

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
		let exec_ctx = session.with_eval(columns.clone(), row_count);

		let computed: Vec<&ResolvedExpr> = lowered_exprs
			.iter()
			.filter(|lowered_expr| lowered_expr.access_column_name().is_none())
			.collect();
		let mut computed = ResolvedExpr::evaluate_each(&exec_ctx, &computed)?.into_iter();

		let mut expr_columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(lowered_exprs.len());
		for lowered_expr in lowered_exprs.iter() {
			let col = if let Some(col_name) = lowered_expr.access_column_name() {
				match resolve_column(columns, col_name) {
					Some(index) => (
						columns.schema_ref().fields()[index].clone(),
						columns.column(index).clone(),
					),
					None => none(col_name, row_count),
				}
			} else {
				computed.next().expect("every computed join key was evaluated above")
			};
			expr_columns.push(col);
		}

		let expr_views: Vec<ColumnView> =
			expr_columns.iter().map(ColumnView::try_from).collect::<Result<_, ValueError>>()?;
		for (view, (field, _)) in expr_views.iter().zip(&expr_columns) {
			let ty = view.get_type();
			if matches!(ty.inner_type(), ValueType::Digest { .. }) {
				return Err(error!(join_key_unkeyable(Fragment::internal(field.name()), ty)));
			}
		}

		value_key_hashes(&expr_views, row_count)
	}

	pub(crate) fn unmatched_left_columns(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_row_number = require_row_numbers(left)?[left_idx];

		let (row_numbers, fresh, existing) =
			self.identities(host, &[Self::unmatched_left_key(left_row_number)], identity)?;
		if fresh.is_empty() && existing.is_empty() {
			return Ok(Emitted::empty());
		}

		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		let built = builder.unmatched_left(&row_numbers[..1], left, &[left_idx], &self.right_schema)?;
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

	fn split(built: RecordBatch, fresh: &[usize], existing: &[usize]) -> Result<Emitted, ValueError> {
		Ok(Emitted {
			fresh: JoinedColumnsBuilder::retain_rows(&built, fresh)?,
			existing: JoinedColumnsBuilder::retain_rows(&built, existing)?,
		})
	}

	pub(crate) fn unmatched_left_columns_batch(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}

		let left_numbers = require_row_numbers(left)?;
		let composite_keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		let built = builder.unmatched_left(&row_numbers, left, left_indices, &self.right_schema)?;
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
		left: &RecordBatch,
		left_idx: usize,
		right: &RecordBatch,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let right_count = right.num_rows();
		if right_count == 0 {
			return Ok(Emitted::empty());
		}

		let left_row_number = require_row_numbers(left)?[left_idx];
		let right_numbers = require_row_numbers(right)?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..right_count)
			.map(|right_idx| {
				let right_row_number = right_numbers[right_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_one_to_many(&row_numbers, left, left_idx, right)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_many_to_one(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		right: &RecordBatch,
		right_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_count = left.num_rows();
		if left_count == 0 {
			return Ok(Emitted::empty());
		}

		let right_row_number = require_row_numbers(right)?[right_idx];
		let left_numbers = require_row_numbers(left)?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..left_count)
			.map(|left_idx| {
				let left_row_number = left_numbers[left_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_many_to_one(&row_numbers, left, right, right_idx)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_cartesian(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		right: &RecordBatch,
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

		let left_numbers = require_row_numbers(left)?;
		let right_numbers = require_row_numbers(right)?;
		for &left_idx in left_indices {
			let left_row_number = left_numbers[left_idx];
			for &right_idx in right_indices {
				let right_row_number = right_numbers[right_idx];
				composite_keys.push(Self::make_composite_key(left_row_number, right_row_number));
			}
		}

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_cartesian(&row_numbers, left, left_indices, right, right_indices)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn pick(&self) -> &JoinPick {
		self.pick.as_ref().expect("a latest strategy runs only when the join carries a pick")
	}

	pub(crate) fn join_left_with_slot(
		&self,
		left: &RecordBatch,
		left_indices: &[usize],
		slot: &RecordBatch,
		row_numbers: &[RowNumber],
	) -> Result<RecordBatch, ValueError> {
		let builder = self.columns.builder(left.schema_ref(), slot.schema_ref());
		builder.join_cartesian(row_numbers, left, left_indices, slot, &[0])
	}

	pub(crate) fn unmatched_left_latest(
		&self,
		left: &RecordBatch,
		left_indices: &[usize],
		row_numbers: &[RowNumber],
	) -> Result<RecordBatch, ValueError> {
		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		builder.unmatched_left(row_numbers, left, left_indices, &self.right_schema)
	}

	pub(crate) fn latest_columns_slots(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		slots: &RecordBatch,
		slot_of_row: &[Option<usize>],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = require_row_numbers(left)?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built = match slot_of_row.iter().any(Option::is_some) {
			true => self.columns.builder(left.schema_ref(), slots.schema_ref()).join_slots(
				&row_numbers,
				left,
				left_indices,
				slots,
				slot_of_row,
			)?,
			false => self.columns.builder(left.schema_ref(), &self.right_schema).unmatched_left(
				&row_numbers,
				left,
				left_indices,
				&self.right_schema,
			)?,
		};
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn latest_columns(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		slot: Option<&RecordBatch>,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = require_row_numbers(left)?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built =
			match slot {
				Some(slot) => self
					.columns
					.builder(left.schema_ref(), slot.schema_ref())
					.join_cartesian(&row_numbers, left, left_indices, slot, &[0])?,
				None => self.columns.builder(left.schema_ref(), &self.right_schema).unmatched_left(
					&row_numbers,
					left,
					left_indices,
					&self.right_schema,
				)?,
			};
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn entry(
		&self,
		host: &mut dyn HostContext,
		side: JoinSide,
		mut columns: RecordBatch,
	) -> Result<RecordBatch, ValueError> {
		let kept = match side {
			JoinSide::Left => &self.left_kept,
			JoinSide::Right => &self.right_kept,
		};
		decode_dictionary_columns_except(&mut columns, host, kept)?;
		Ok(columns)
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
