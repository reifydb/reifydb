// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_schema::SchemaRef;
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	flow::dag::FlowDag,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	internal_error,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		dictionary::DictionaryId,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{
			ValueType,
			field::{FieldType, from_field},
		},
	},
};
use smallvec::SmallVec;

use crate::{
	error::FlowGraphError,
	operator::append::lane::{AppendLanes, assign_lanes},
};

pub mod lane;
pub mod lanes;

pub struct AppendOperator {
	operator: OperatorId,

	parent_layout: Option<RowLayout>,

	input_layouts: Vec<Option<RowLayout>>,

	input_nodes: Vec<OperatorId>,

	lanes: AppendLanes,
}

fn check_lanes(first: &SchemaRef, second: &SchemaRef) -> Result<(), ValueError> {
	for field in first.fields() {
		let Ok(other) = second.field_with_name(field.name()) else {
			continue;
		};
		if let (Some(expected), Some(found)) = (lane_type(&from_field(field)?), lane_type(&from_field(other)?))
			&& expected != found
		{
			return Err(ValueError::from(FlowGraphError::AppendLaneMismatch {
				column: field.name().clone(),
				expected: describe(&expected),
				found: describe(&found),
			}));
		}
	}
	Ok(())
}

fn lane_type(field: &FieldType) -> Option<(ValueType, Option<DictionaryId>)> {
	match field.value_type.as_ref().map(ValueType::inner_type) {
		None | Some(ValueType::Any) => None,
		Some(value_type) => Some((value_type.clone(), field.dictionary_id)),
	}
}

fn describe((value_type, dictionary): &(ValueType, Option<DictionaryId>)) -> String {
	match dictionary {
		Some(dictionary) => format!("{value_type} of dictionary {}", dictionary.0),
		None => value_type.to_string(),
	}
}

impl AppendOperator {
	pub fn new(
		operator: OperatorId,
		parent_layout: Option<RowLayout>,
		input_nodes: Vec<OperatorId>,
		lanes: AppendLanes,
	) -> Self {
		reifydb_assertions! {
			assert!(
				input_nodes.len() == 2,
				"append is binary: the lane assignment gives each chain leaf exactly one lane, and a \
				 wider node would leave its extra inputs unstamped"
			);
		}

		Self {
			operator,
			input_layouts: vec![parent_layout.clone(); input_nodes.len()],
			parent_layout,
			input_nodes,
			lanes,
		}
	}

	pub fn from_flow(
		flow: &FlowDag,
		operator: OperatorId,
		inputs: &[OperatorId],
		mut parent_layouts: Vec<Option<RowLayout>>,
	) -> Result<Self, ValueError> {
		if inputs.len() != 2 {
			return Err(ValueError::from(FlowGraphError::NodeInputArity {
				operator: "Append",
				expected: "exactly 2",
				found: inputs.len(),
			}));
		}
		if let [Some(first), Some(second)] = parent_layouts.as_slice() {
			check_lanes(&first.user_schema(), &second.user_schema())?;
		}
		let input_layouts = parent_layouts.clone();
		let second_system = parent_layouts[1].as_ref().map(RowLayout::system_columns).unwrap_or_default();
		let parent_layout = parent_layouts
			.swap_remove(0)
			.map(|first| {
				let missing: Vec<SystemColumn> = second_system
					.into_iter()
					.filter(|column| !first.system_columns().contains(column))
					.collect();
				first.with_system_columns(missing)
			})
			.transpose()?;
		let lanes = assign_lanes(flow, operator)?;
		let mut append = Self::new(operator, parent_layout, inputs.to_vec(), lanes);
		append.input_layouts = input_layouts;
		Ok(append)
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}

	fn parent_index_for_origin(&self, origin: &ChangeOrigin) -> Option<usize> {
		match origin {
			ChangeOrigin::Flow(from_node) => self.input_nodes.iter().position(|n| n == from_node),
			ChangeOrigin::Object(_) => None,
		}
	}

	fn restamped(&self, parent_index: usize, rows: &[Row], numbering: &[Row]) -> Result<Vec<Row>, ValueError> {
		let Some(input) = self.input_layouts[parent_index].as_ref() else {
			return Err(internal_error!("append input {} has no layout", parent_index));
		};
		let Some(output) = self.parent_layout.as_ref() else {
			return Err(internal_error!("append {} has no output layout", self.operator.0));
		};
		let input = rows_layout(input, rows)?;
		let row_numbers = input
			.columns()
			.iter()
			.find(|column| column.name == SystemColumn::RowNumbers.name())
			.map(|column| column.slot)
			.ok_or_else(|| internal_error!("append input {} rows carry no row numbers", parent_index))?;
		let sources: Vec<Option<RowSlot>> = output
			.columns()
			.iter()
			.map(|column| match column.name == SystemColumn::RowNumbers.name() {
				true => None,
				false => input
					.columns()
					.iter()
					.find(|found| found.name == column.name)
					.map(|found| found.slot),
			})
			.collect();
		rows.iter()
			.zip(numbering)
			.map(|(row, numbered)| {
				let Value::Uint64(source_row) = numbered.value(row_numbers) else {
					return Err(internal_error!(
						"append input {} row number is not a uint64",
						parent_index
					));
				};
				let stamped = self.lanes.stamp(parent_index, RowNumber(source_row));
				let values = sources
					.iter()
					.zip(output.columns())
					.map(|(source, column)| {
						match (source, column.name == SystemColumn::RowNumbers.name()) {
							(_, true) => Value::Uint64(stamped.0),
							(Some(slot), false) => row.value(*slot),
							(None, false) => Value::none_of(
								column.field_type
									.value_type
									.as_ref()
									.map(|value_type| {
										value_type.inner_type().clone()
									})
									.unwrap_or(ValueType::Any),
							),
						}
					})
					.collect();
				Ok(Row::new(SmallVec::new(), values))
			})
			.collect()
	}
}

impl AppendOperator {
	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn apply(&mut self, change: Change) -> Result<Change, ValueError> {
		let parent_origin = change.origin.clone();
		let mut result_diffs = Vec::with_capacity(change.diffs.len());

		for diff in change.diffs {
			let diff_origin = diff.origin().cloned().unwrap_or_else(|| parent_origin.clone());
			let parent_index = self.parent_index_for_origin(&diff_origin).ok_or_else(|| {
				ValueError::from(FlowGraphError::UnknownDiffOrigin {
					operator: "Append",
					origin: Some(format!("{:?}", diff_origin)),
				})
			})?;
			if diff.row_count() == 0 {
				continue;
			}
			result_diffs.push(match diff {
				Diff::Insert {
					post,
					..
				} => Diff::insert(self.restamped(parent_index, &post, &post)?),
				Diff::Update {
					pre,
					post,
					..
				} => Diff::update(
					self.restamped(parent_index, &pre, &pre)?,
					self.restamped(parent_index, &post, &pre)?,
				),
				Diff::Remove {
					pre,
					..
				} => Diff::remove(self.restamped(parent_index, &pre, &pre)?),
			});
		}

		Ok(Change::from_flow(self.operator, change.version, result_diffs, change.changed_at))
	}
}

#[cfg(test)]
mod tests;
