// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	model::{
		interface::{catalog::flow::OperatorId, flow::OperatorCapability},
		metrics::heap::HeapSize,
	},
	sdk::{
		error::SdkError,
		flow::operator::{
			OperatorMetadata,
			column::operator::OperatorColumn,
			context::{GuestContext, Windowed},
			kind::{CarryKind, OperatorKind, WindowedKind},
			parameter::OperatorParameter,
			view::{ColumnsView, RowView},
			windowed::operator::{CarryEmit, Emit, NoRolling, WindowedOperator},
		},
		row,
	},
	window::{
		accumulator::invertible::moments::Moments, coord::ByDateTime, settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_value::{
	config::ExtensionParams,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

#[reifydb::r#macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct GroupPlainWindow {
	g: i32,
	total: i64,
}

row!(GroupPlainWindow {
	g: i32,
	total: i64
});

pub struct GroupPlain;

impl WindowedOperator for GroupPlain {
	type Coord = ByDateTime;
	type GroupKey = i32;
	type Accumulator = Moments;
	type Output = GroupPlainWindow;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<ByDateTime>, SdkError> {
						Ok(row.row_time().map(ByDateTime))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(i32, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(i32, f64)>, SdkError> {
						let (Some(g), Some(v)) = (row.i32("g")?, row.i32("v")?) else {
							return Ok(None);
						};
						Ok(Some((g, v as f64)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> Moments {
		Moments::default()
	}
}

impl Emit for GroupPlain {
	type Kinds = NoRolling;

	fn build_output(
		&self,
		group: &i32,
		_span: WindowSpan<ByDateTime>,
		value: &Moments,
	) -> Option<GroupPlainWindow> {
		Some(GroupPlainWindow {
			g: *group,
			total: value.sum() as i64,
		})
	}
}

impl OperatorMetadata for GroupPlain {
	const NAME: &'static str = "group_plain";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Sums v per g over tumbling windows";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "v",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Summed value",
			dictionary_of: None,
		},
	];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "total",
			type_constraint: TypeConstraint::of(ValueType::Int64),
			description: "Window sum",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for GroupPlain {
	type Kind = WindowedKind;
}

#[reifydb::r#macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct GroupCarryWindow {
	g: i32,
	total: i64,
	carried_in: i64,
}

row!(GroupCarryWindow {
	g: i32,
	total: i64,
	carried_in: i64
});

pub struct GroupCarry;

impl WindowedOperator for GroupCarry {
	type Coord = ByDateTime;
	type GroupKey = i32;
	type Accumulator = Moments;
	type Output = GroupCarryWindow;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<ByDateTime>, SdkError> {
						Ok(row.row_time().map(ByDateTime))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(i32, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(i32, f64)>, SdkError> {
						let (Some(g), Some(v)) = (row.i32("g")?, row.i32("v")?) else {
							return Ok(None);
						};
						Ok(Some((g, v as f64)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> Moments {
		Moments::default()
	}
}

impl CarryEmit for GroupCarry {
	type Carry = f64;

	fn build_output(
		&self,
		group: &i32,
		_span: WindowSpan<ByDateTime>,
		value: &Moments,
		prev: Option<&f64>,
	) -> Option<GroupCarryWindow> {
		Some(GroupCarryWindow {
			g: *group,
			total: value.sum() as i64,
			carried_in: prev.copied().unwrap_or(0.0) as i64,
		})
	}

	fn carry_forward(&self, value: &Moments, prev: Option<&f64>) -> Option<f64> {
		Some(prev.copied().unwrap_or(0.0) + value.sum())
	}
}

impl OperatorMetadata for GroupCarry {
	const NAME: &'static str = "group_carry";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Sums v per g over tumbling windows, carrying the running total";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "v",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Summed value",
			dictionary_of: None,
		},
	];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "total",
			type_constraint: TypeConstraint::of(ValueType::Int64),
			description: "Window sum",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "carried_in",
			type_constraint: TypeConstraint::of(ValueType::Int64),
			description: "Running total of the earlier windows",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for GroupCarry {
	type Kind = CarryKind;
}
