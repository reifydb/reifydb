// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice::from_ref};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::{
	accumulator::invertible::{
		entry_map::EntryMapAccumulator, keyed::KeyedInvertibleAccumulator, moments::Moments,
	},
	coord::ByDateTime,
	settings::WindowSettings,
	span::WindowSpan,
	state::seal::coord::Coord,
};
use reifydb_model::{
	flow::parameter::ParameterKind,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::{
		ManagedKey, UnmanagedKey,
		group::GroupId,
		range::{managed_key_in, unmanaged_key_in},
	},
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_value::{
	config::ExtensionParams,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, dictionary::DictionaryId, duration::Duration,
		row_number::RowNumber, value_type::ValueType,
	},
};

use crate::{
	error::SdkError,
	flow::operator::{
		ManagedOperator, NostateOperator, OperatorMetadata, UnmanagedOperator,
		column::operator::OperatorColumn,
		context::{ClassState, GuestContext, Managed, Nostate, Target, Unmanaged, Windowed},
		kind::{CarryKind, ManagedKind, NostateKind, OperatorKind, TopKKind, UnmanagedKind, WindowedKind},
		parameter::OperatorParameter,
		timer::Timer,
		view::{ChangeView, ColumnsView, DiffView, RowView},
		windowed::operator::{AllKinds, CarryEmit, Emit, WindowedOperator},
	},
	row,
};

pub const NAMES: DictionaryId = DictionaryId(9);
const COUNTED: &[OperatorColumn] = &[column("name", ValueType::Utf8), column("count", ValueType::Uint64)];
const BARS: &[OperatorColumn] = &[
	column("name", ValueType::Utf8),
	column("start", ValueType::Uint64),
	column("total", ValueType::Float64),
	column("carried", ValueType::Float64),
];

const fn column(name: &'static str, value_type: ValueType) -> OperatorColumn {
	OperatorColumn {
		name,
		type_constraint: TypeConstraint::of(value_type),
		description: "",
		dictionary_of: None,
	}
}

macro_rules! metadata {
	($operator:ty, $name:literal, $output:expr) => {
		metadata!($operator, $name, $output, &[]);
	};
	($operator:ty, $name:literal, $output:expr, $parameters:expr) => {
		impl OperatorMetadata for $operator {
			const NAME: &'static str = $name;
			const VERSION: &'static str = "1.2.3";
			const DESCRIPTION: &'static str = "a guest of the binding tests";
			const PARAMETERS: &'static [OperatorParameter] = $parameters;
			const INPUT_COLUMNS: &'static [OperatorColumn] =
				&[column("name", ValueType::Utf8), column("price", ValueType::Float64)];
			const OUTPUT_COLUMNS: &'static [OperatorColumn] = $output;
			const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
		}
	};
}

#[derive(Clone)]
struct Counted {
	name: String,
	count: u64,
}

row!(Counted {
	name: String,
	count: u64
});

fn names(change: &impl ChangeView) -> Result<Vec<(String, RowNumber)>, SdkError> {
	let mut names = Vec::new();
	for index in 0..change.diff_count() {
		let diff = change.diff(index).unwrap();
		let Some(columns) = diff.post() else {
			continue;
		};
		for row in 0..columns.row_count() {
			let row = columns.row(row).unwrap();
			names.push((row.utf8("name")?.unwrap().to_string(), row.row_number().unwrap()));
		}
	}
	Ok(names)
}

fn group(name: &str) -> GroupId {
	GroupId::of(&EncodedKey::new(name))
}

pub struct Counter {
	seen: u64,
}

metadata!(Counter, "counter", COUNTED);

impl OperatorKind for Counter {
	type Kind = ManagedKind;
}

fn counter_key(name: &str) -> ManagedKey {
	managed_key_in(group(name), b"count").unwrap()
}

impl ManagedOperator for Counter {
	fn create(operator: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self {
			seen: operator.0 * 100,
		})
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Managed>, change: impl ChangeView) -> Result<(), SdkError> {
		let time = [ctx.batch_time()];
		for (name, _) in names(&change)? {
			self.seen += 1;
			let key = counter_key(&name);
			let mut batch = ctx.state().batch::<u64>(from_ref(&key))?;
			let before = batch.get(0)?;
			let count = before.unwrap_or_default() + 1;
			batch.set(0, &count)?;
			batch.commit(&mut ctx.state())?;
			let (number, _) = ctx.get_or_create_row_numbers_for_groups(&[group(&name)])?[0];
			let row = |count| Counted {
				name: name.clone(),
				count,
			};
			match before {
				Some(before) => {
					let (pre, post) = (row(before), row(count));
					ctx.emit_update(Target::All, [&pre], [&post], &[number], &time, &time)?
				}
				None => ctx.emit_insert(Target::All, [&row(count)], &[number], &time)?,
			}
			let due = ctx.batch_time().saturating_add(Duration::from_nanoseconds_const(10));
			ctx.arm_timer(due, TimerKind::Tick, &EncodedKey::new(name))?;
		}
		Ok(())
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext<Managed>, timer: Timer<'_>) -> Result<(), SdkError> {
		let name = String::from_utf8(timer.key.to_vec()).unwrap();
		let key = counter_key(&name);
		let Some(count) = ClassState::<Managed>::get::<u64>(&ctx.state(), from_ref(&key))?[0] else {
			return Err(SdkError::OperatorError(format!("{name} was never counted")));
		};
		ctx.state().remove(from_ref(&key))?;
		let number = ctx.get_row_numbers_for_groups(&[group(&name)])?[0].unwrap();
		let gone = Counted {
			name,
			count,
		};
		ctx.emit_remove(Target::All, [&gone], &[number], &[timer.due])
	}

	fn sample(&self) -> Option<OperatorSample> {
		let mut sample = OperatorSample::default();
		sample.drops.refused_session_rows = Some(self.seen);
		Some(sample)
	}
}

pub struct Latest;

metadata!(Latest, "latest", COUNTED);

impl OperatorKind for Latest {
	type Kind = UnmanagedKind;
}

fn latest_key(name: &str) -> UnmanagedKey {
	unmanaged_key_in(group(name), b"row").unwrap()
}

impl UnmanagedOperator for Latest {
	const UNMANAGED_BECAUSE: &'static str = "the test drops its own rows";

	fn create(_: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, change: impl ChangeView) -> Result<(), SdkError> {
		let time = [ctx.batch_time()];
		for (name, number) in names(&change)? {
			let keys = [latest_key(&name)];
			let known = ctx.state().contains(&keys)?[0];
			let before = ctx.state().get::<u64>(&keys)?[0];
			assert_eq!(known, before.is_some());
			ctx.state().set(&[(latest_key(&name), number.0)])?;
			let out = ctx.mint_row_numbers(1)?;
			let row = Counted {
				name,
				count: before.unwrap_or_default(),
			};
			ctx.emit_insert(Target::All, [&row], &[out], &time)?;
		}
		Ok(())
	}
}

pub struct Rename;

metadata!(
	Rename,
	"rename",
	COUNTED,
	&[OperatorParameter {
		name: "refuse",
		kind: ParameterKind::Text,
		required: false,
		description: "refuses to be created",
	}]
);

impl OperatorKind for Rename {
	type Kind = NostateKind;
}

impl NostateOperator for Rename {
	fn create(_: OperatorId, params: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		match params.get("refuse")? {
			Some(reason) => Err(SdkError::Configuration(format!("{} refuses {reason:?}", params.name()))),
			None => Ok(Self),
		}
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Nostate>, change: impl ChangeView) -> Result<(), SdkError> {
		let time = [ctx.batch_time()];
		for (name, number) in names(&change)? {
			let found = ctx.dictionary_find(NAMES, &[Value::utf8(name.clone())])?[0];
			ctx.dictionary_intern(NAMES, &[Value::utf8(name.clone())])?;
			let row = Counted {
				name: name.to_uppercase(),
				count: u64::from(found.is_some()),
			};
			ctx.emit_insert(Target::Member(1), [&row], &[number], &time)?;
		}
		Ok(())
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct Bar {
	name: String,
	start: u64,
	total: f64,
	carried: f64,
}

row!(Bar {
	name: String,
	start: u64,
	total: f64,
	carried: f64
});

fn row_times(cols: &impl ColumnsView, rows: &[usize]) -> Vec<Option<ByDateTime>> {
	rows.iter().map(|&row| cols.row(row).and_then(|row| row.row_time()).map(ByDateTime)).collect()
}

fn prices(cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
	rows.iter()
		.map(|&row| {
			let row = cols.row(row).unwrap();
			let number = row.row_number().unwrap().0;
			Ok(row.utf8("name")?
				.zip(row.f64("price")?)
				.map(|(name, price)| (name.to_string(), (number, price))))
		})
		.collect()
}

macro_rules! windowed {
	($operator:ident, $accumulator:ty, $output:ty) => {
		impl WindowedOperator for $operator {
			type Coord = ByDateTime;
			type GroupKey = String;
			type Accumulator = $accumulator;
			type Output = $output;

			fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
				Ok(Self)
			}

			fn coord(
				&self,
				cols: &impl ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<ByDateTime>>, SdkError> {
				Ok(row_times(cols, rows))
			}

			fn extract(
				&self,
				_: &mut impl GuestContext<Windowed>,
				cols: &impl ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
				prices(cols, rows)
			}

			fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> $accumulator {
				Default::default()
			}
		}
	};
}

pub struct Bars;

metadata!(Bars, "bars", BARS);

impl OperatorKind for Bars {
	type Kind = WindowedKind;
}

windowed!(Bars, EntryMapAccumulator<u64, f64>, Bar);

impl Emit for Bars {
	type Kinds = AllKinds;

	fn build_output(&self, name: &String, span: WindowSpan<ByDateTime>, value: &BTreeMap<u64, f64>) -> Option<Bar> {
		(!value.is_empty()).then(|| Bar {
			name: name.clone(),
			start: span.start.to_order(),
			total: value.values().sum(),
			carried: 0.0,
		})
	}
}

pub struct RollingBars;

metadata!(RollingBars, "rolling_bars", BARS);

impl OperatorKind for RollingBars {
	type Kind = WindowedKind;
}

windowed!(RollingBars, KeyedInvertibleAccumulator<u64, Moments>, Bar);

impl Emit for RollingBars {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		name: &String,
		_: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, Moments>,
	) -> Option<Bar> {
		(!value.is_empty()).then(|| Bar {
			name: name.clone(),
			start: 0,
			total: value.values().map(Moments::sum).sum(),
			carried: 0.0,
		})
	}
}

pub struct CarriedBars;

metadata!(CarriedBars, "carried_bars", BARS);

impl OperatorKind for CarriedBars {
	type Kind = CarryKind;
}

windowed!(CarriedBars, EntryMapAccumulator<u64, f64>, Bar);

impl CarryEmit for CarriedBars {
	type Carry = f64;

	fn build_output(
		&self,
		name: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		previous: Option<&f64>,
	) -> Option<Bar> {
		(!value.is_empty()).then(|| Bar {
			name: name.clone(),
			start: span.start.to_order(),
			total: value.values().sum(),
			carried: previous.copied().unwrap_or_default(),
		})
	}

	fn carry_forward(&self, value: &BTreeMap<u64, f64>, _: Option<&f64>) -> Option<f64> {
		value.last_key_value().map(|(_, price)| *price)
	}
}

pub struct TopRows;

metadata!(TopRows, "top_rows", BARS);

impl OperatorKind for TopRows {
	type Kind = TopKKind;
}

windowed!(TopRows, KeyedInvertibleAccumulator<u64, Moments>, BTreeMap<u32, Bar>);

impl Emit for TopRows {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		name: &String,
		_: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, Moments>,
	) -> Option<BTreeMap<u32, Bar>> {
		let mut ranked: Vec<f64> = value.values().map(Moments::sum).collect();
		ranked.sort_by(|left, right| right.total_cmp(left));
		let bar = |(rank, total)| {
			let bar = Bar {
				name: name.clone(),
				start: u64::from(rank),
				total,
				carried: 0.0,
			};
			(rank, bar)
		};
		(!ranked.is_empty()).then(|| (0..).zip(ranked).take(2).map(bar).collect())
	}
}

pub fn at(millis: i64) -> DateTime {
	DateTime::from_millis(millis)
}

pub struct Sides;

metadata!(Sides, "sides", COUNTED);

impl OperatorKind for Sides {
	type Kind = NostateKind;
}

impl NostateOperator for Sides {
	fn create(_: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Nostate>, change: impl ChangeView) -> Result<(), SdkError> {
		let time = [ctx.batch_time()];
		let diff = change.diff(0).unwrap();
		for (side, columns) in (0..).zip([diff.pre().unwrap(), diff.post().unwrap()]) {
			let row = Counted {
				name: columns.row(0).unwrap().utf8("name")?.unwrap().to_string(),
				count: side,
			};
			ctx.emit_insert(Target::All, [&row], &[RowNumber(side)], &time)?;
		}
		Ok(())
	}
}
