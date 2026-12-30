// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicUsize, Ordering};

use reifydb_flow_window::{coord::ByDateTime, settings::WindowSettings, span::WindowSpan};
use reifydb_model::{
	common::{WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, Windows},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		parameter::OperatorParameter,
		windowed::{
			operator::{Emit, NoRolling, WindowedOperator},
			row::RowDriver,
		},
	},
	row,
};
use reifydb_testing::sdk::last_value::LastValue;
use reifydb_value::{config::ExtensionParams, value::duration::Duration};

const REFUSED_SECONDS: i64 = 90;
const REFUSAL: &str = "picky_window refuses a 90 second window";

static CHECKS: AtomicUsize = AtomicUsize::new(0);

#[reifydb_macro::operator_state]
#[derive(Clone, HeapSize)]
struct PickyOut {
	v: i64,
}

row!(PickyOut {
	v: i64
});

struct PickyWindow;

impl OperatorMetadata for PickyWindow {
	const NAME: &'static str = "picky_window";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for PickyWindow {
	type Coord = ByDateTime;
	type GroupKey = u32;
	type Accumulator = LastValue<i64>;
	type Output = PickyOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn check_window(&self, settings: &WindowSettings<ByDateTime>) -> Result<(), SdkError> {
		CHECKS.fetch_add(1, Ordering::SeqCst);
		if settings.size == Some(seconds(REFUSED_SECONDS)) {
			return Err(SdkError::OperatorError(REFUSAL.to_string()));
		}
		Ok(())
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> LastValue<i64> {
		LastValue::default()
	}
}

impl Emit for PickyWindow {
	type Kinds = NoRolling;

	fn build_output(&self, _group: &u32, _span: WindowSpan<ByDateTime>, _value: &i64) -> Option<PickyOut> {
		None
	}
}

fn seconds(n: i64) -> Duration {
	Duration::from_seconds(n).unwrap()
}

fn tumbling(size: i64) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(seconds(size)),
			},
			None,
		),
		drop: None,
		forget: None,
	}
}

fn create(size: i64) -> Result<RowDriver<PickyWindow>, SdkError> {
	RowDriver::<PickyWindow>::create(
		OperatorId(1),
		&ExtensionParams::new("picky_window", Default::default()),
		&tumbling(size),
	)
}

#[test]
fn a_driver_asks_the_operator_once_per_create_and_fails_on_the_window_it_refuses() {
	// Without exactly one check_window call at driver create, a refused window size would mount and take rows.
	let before = CHECKS.load(Ordering::SeqCst);

	let Err(err) = create(REFUSED_SECONDS) else {
		panic!("the driver must fail to create on a window the operator refuses");
	};
	assert!(err.to_string().contains(REFUSAL), "expected the operator's refusal, got: {err}");
	assert_eq!(CHECKS.load(Ordering::SeqCst), before + 1);

	assert!(create(60).is_ok());
	assert_eq!(CHECKS.load(Ordering::SeqCst), before + 2);
}
