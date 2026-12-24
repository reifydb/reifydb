// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_model::{
	interface::change::Diff, internal_err, key::operator::state::group::GroupId, state::join::ContentVersion,
};
use reifydb_value::{error::ValueError, reifydb_assertions, util::hash::Hash128, value::row_number::RowNumber};

use crate::operator::{
	host::HostContext,
	join::{
		Identity,
		operator::JoinOperator,
		published::{PublishedLedger, PublishedRight},
		rows::SideRows,
		store::Store,
		strategy::{
			UpdateKeys,
			hash::{
				decode::{columns_from_block, decode_runs},
				emit::stream_join_blocks_encoded,
			},
			latest::winning_right_row,
		},
	},
};

pub(crate) struct PublishedJoinContext<'a> {
	pub(crate) ledger: &'a PublishedLedger,
	pub(crate) operator: &'a JoinOperator,
	pub(crate) right_store: &'a Store,
}

pub(crate) fn publish_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &SideRows,
	left_indices: &[usize],
	outer: bool,
) -> Result<Vec<Diff>, ValueError> {
	if left_indices.is_empty() {
		return Ok(Vec::new());
	}
	let group = ctx.right_store.group_of(key_hash);
	let row_numbers = left.row_numbers()?;
	let left_numbers: Vec<RowNumber> = left_indices.iter().map(|&idx| row_numbers[idx]).collect();

	let mut diffs =
		stream_join_blocks_encoded(host, ctx.right_store, key_hash, true, |host, opposite, encoded| {
			let opposite_indices: Vec<usize> = (0..opposite.num_rows()).collect();
			if opposite_indices.is_empty() {
				return Ok(Vec::new());
			}
			reifydb_assertions! {
				assert!(
					encoded.len() == opposite_indices.len(),
					"the ledger walks {} encoded rights while the cartesian walks {} opposite rows; \
					 the two must stay aligned by index or every published pair takes another \
					 pair's row number",
					encoded.len(),
					opposite_indices.len()
				);
			}
			let mut carried = Vec::with_capacity(left_numbers.len() * encoded.len());
			for left_number in &left_numbers {
				for (right_number, content) in encoded {
					carried.push(ctx.ledger.publish(
						host,
						group,
						*left_number,
						*right_number,
						content,
					)?);
				}
			}
			let joined = ctx.operator.join_columns_cartesian(
				host,
				left,
				left_indices,
				opposite,
				&opposite_indices,
				Identity::Carried(&carried),
			)?;
			Ok(joined.published())
		})?;

	if !diffs.is_empty() || !outer {
		ctx.ledger.flush(host)?;
		return Ok(diffs);
	}
	let mut carried = Vec::with_capacity(left_numbers.len());
	for left_number in &left_numbers {
		carried.push(ctx.ledger.publish_unmatched(host, group, *left_number)?);
	}
	ctx.ledger.flush(host)?;
	diffs.extend(ctx
		.operator
		.unmatched_left_columns_batch(host, left, left_indices, Identity::Carried(&carried))?
		.published());
	Ok(diffs)
}

pub(crate) fn withdraw_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &SideRows,
	left_idx: usize,
) -> Result<Vec<Diff>, ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	let left_number = left.row_numbers()?[left_idx];
	let mut withdrawals = Vec::new();
	let mut block = Vec::new();
	for entry in ctx.ledger.published(host, group, left_number)? {
		let right_number = match entry.right {
			PublishedRight::Unmatched => {
				ctx.ledger.release_unmatched(host, group, left_number)?;
				withdrawals.push((entry.row_number, None));
				continue;
			}
			PublishedRight::Row(right_number) => right_number,
		};
		let released = ctx.ledger.release(host, group, left_number, right_number)?;
		let content = match released {
			Some(stashed) => Some(stashed),
			None => ctx.right_store.get_row_in(host, group, right_number)?,
		};
		let Some(content) = content else {
			return internal_err!(
				"left row {} published right row {} but neither its stashed bytes nor the stored row \
				 exist, so the published row can never be withdrawn",
				left_number.0,
				right_number.0
			);
		};
		withdrawals.push((entry.row_number, Some(block.len())));
		block.push((right_number, content));
	}
	ctx.ledger.flush(host)?;

	let runs = decode_runs(host, ctx.right_store, block)?;
	let mut indexes = Vec::new();
	for (run, columns) in runs.iter().enumerate() {
		indexes.extend((0..columns.num_rows()).map(|row| (run, row)));
	}
	let mut out = Vec::new();
	for (row_number, index) in withdrawals {
		let carried = [(row_number, false)];
		match index {
			None => {
				let unmatched = ctx.operator.unmatched_left_columns(
					host,
					left,
					left_idx,
					Identity::Carried(&carried),
				)?;
				out.extend(unmatched.withdrawn());
			}
			Some(index) => {
				let (run, row) = indexes[index];
				let joined = ctx.operator.join_columns_cartesian(
					host,
					left,
					&[left_idx],
					&runs[run],
					&[row],
					Identity::Carried(&carried),
				)?;
				out.extend(joined.withdrawn());
			}
		}
	}
	Ok(out)
}

pub(crate) fn resync_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	keys: UpdateKeys,
	pre: &SideRows,
	post: &SideRows,
	left_idx: usize,
	outer: bool,
) -> Result<Vec<Diff>, ValueError> {
	let mut out = withdraw_joined(host, ctx, keys.pre, pre, left_idx)?;
	out.extend(publish_joined(host, ctx, keys.post, post, &[left_idx], outer)?);
	Ok(out)
}

pub(crate) fn publish_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &SideRows,
	left_indices: &[usize],
	outer: bool,
	reuse: Option<RowNumber>,
) -> Result<Option<Vec<Row>>, ValueError> {
	if left_indices.is_empty() {
		return Ok(None);
	}
	let group = ctx.right_store.group_of(key_hash);
	let row_numbers = left.row_numbers()?;
	let left_numbers: Vec<RowNumber> = left_indices.iter().map(|&idx| row_numbers[idx]).collect();

	let Some((number, content, slot)) = winning_right_row(host, ctx.right_store, group)? else {
		if !outer {
			return Ok(None);
		}
		let mut ids = Vec::with_capacity(left_numbers.len());
		for left_number in &left_numbers {
			ids.push(ctx.ledger.publish_unmatched_as(host, group, *left_number, reuse)?.0);
		}
		ctx.ledger.flush(host)?;
		return Ok(Some(ctx.operator.unmatched_left_latest(left, left_indices, &ids)?));
	};

	let mut ids = Vec::with_capacity(left_numbers.len());
	for left_number in &left_numbers {
		ids.push(ctx.ledger.publish_as(host, group, *left_number, number, &content, reuse)?.0);
	}
	ctx.ledger.flush(host)?;
	Ok(Some(ctx.operator.join_left_with_slot(left, left_indices, &slot, &ids)?))
}

pub(crate) fn withdraw_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	group: GroupId,
	left: &SideRows,
	left_idx: usize,
) -> Result<Option<(Vec<Row>, RowNumber)>, ValueError> {
	let left_number = left.row_numbers()?[left_idx];
	let mut entries = ctx.ledger.published(host, group, left_number)?;
	let Some(entry) = entries.pop() else {
		ctx.ledger.flush(host)?;
		return Ok(None);
	};
	if !entries.is_empty() {
		return internal_err!(
			"left row {} holds {} published rows, but a latest join publishes at most one per left row",
			left_number.0,
			entries.len() + 1
		);
	}
	let right_number = match entry.right {
		PublishedRight::Unmatched => {
			ctx.ledger.release_unmatched(host, group, left_number)?;
			ctx.ledger.flush(host)?;
			let columns = ctx.operator.unmatched_left_latest(left, &[left_idx], &[entry.row_number])?;
			return Ok(Some((columns, entry.row_number)));
		}
		PublishedRight::Row(right_number) => right_number,
	};
	let released = ctx.ledger.release(host, group, left_number, right_number)?;
	let content = match released {
		Some(stashed) => Some(stashed),
		None => match winning_right_row(host, ctx.right_store, group)? {
			Some((held, content, _)) if held == right_number => Some(content),
			_ => None,
		},
	};
	let Some(content) = content else {
		return internal_err!(
			"left row {} published right row {} but neither its stashed bytes nor the winning slot \
			 hold it, so the published row can never be withdrawn",
			left_number.0,
			right_number.0
		);
	};
	ctx.ledger.flush(host)?;
	let slot = columns_from_block(host, ctx.right_store, vec![(right_number, content)])?;
	let columns = ctx.operator.join_left_with_slot(left, &[left_idx], &slot, &[entry.row_number])?;
	Ok(Some((columns, entry.row_number)))
}

pub(crate) fn current_published_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	group: GroupId,
	left: RowNumber,
) -> Result<Option<(SideRows, RowNumber)>, ValueError> {
	let Some((number, content, slot)) = winning_right_row(host, ctx.right_store, group)? else {
		return Ok(None);
	};
	let mut records = ctx.ledger.published(host, group, left)?;
	ctx.ledger.flush(host)?;
	let Some(entry) = records.pop() else {
		return Ok(None);
	};
	if !records.is_empty()
		|| entry.right != PublishedRight::Row(number)
		|| entry.version != ContentVersion::of(&content)
	{
		return Ok(None);
	}
	Ok(Some((slot, entry.row_number)))
}

pub(crate) fn stash_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
) -> Result<(), ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	match winning_right_row(host, ctx.right_store, group)? {
		Some((number, content, _)) => {
			ctx.ledger.stash(host, group, number, &content)?;
			ctx.ledger.flush(host)
		}
		None => Ok(()),
	}
}

pub(crate) fn stash_right(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	row_number: RowNumber,
) -> Result<(), ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	let Some(content) = ctx.right_store.get_row_in(host, group, row_number)? else {
		return Ok(());
	};
	ctx.ledger.stash(host, group, row_number, &content)?;
	ctx.ledger.flush(host)
}
