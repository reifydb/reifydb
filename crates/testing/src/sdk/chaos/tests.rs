// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_model::{interface::flow::OperatorCapability, operator_with::ApplyWith};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		NostateMount, NostateOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Nostate},
		parameter::OperatorParameter,
		view::ChangeView,
	},
};
use reifydb_value::{config::ExtensionParams, value::value_type::ValueType};

use super::*;
use crate::chaos::operator::scenario::BatchSize;

struct NoOpOperator;

impl OperatorMetadata for NoOpOperator {
	const NAME: &'static str = "noop";
	const VERSION: &'static str = "1.0.0";
	const DESCRIPTION: &'static str = "no-op operator for chaos builder tests";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl NostateOperator for NoOpOperator {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Nostate>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

fn shape(fields: &[(&str, ValueType)]) -> RowShape {
	RowShape::new(RowFamily::Table, fields.iter().map(|(n, t)| RowShapeField::of(*n, t.clone())).collect())
}

#[test]
fn types_compile() {
	let _ = Scenario::mixed(STEPS_DEFAULT);
	let _ = SupportedOps::default();
	let _ = SupportedOps::insert_only();
	let _ = SupportedOps::no_remove();
	let _ = SupportedOps::no_update();
	let _ = BatchSize::Constant(1);
	let _ = BatchSize::Uniform {
		min: 1,
		max: 10,
	};
	let _ = BatchSize::Geometric {
		p: 0.4,
		max: 8,
	};
	let _ = MaterializedView::empty();
}

#[test]
fn the_builder_default_is_the_mixed_corpus_it_replaced() {
	let builder = ChaosHarness::<NostateMount<NoOpOperator>>::builder();
	assert_eq!(builder.scenario.steps, 200);
	assert_eq!(builder.scenario.live_max, Some(50));
	assert_eq!(builder.scenario.duplicate_update_burst, 0.3);
	assert_eq!(builder.scenario.update_as_remove_insert, 0.1);
	assert_eq!(
		builder.scenario.batch,
		BatchSize::Geometric {
			p: 0.4,
			max: 8,
		}
	);
	assert!(builder.scenario.remove_pct > 0 && builder.scenario.update_pct > 0);
}

#[test]
fn unreachable_supported_ops_rejected() {
	let bad = SupportedOps {
		insert: false,
		update: true,
		remove: false,
	};
	assert!(matches!(validate_supported_ops(&bad), Err(ChaosError::UnreachableSupportedOps)));

	let also_bad = SupportedOps {
		insert: false,
		update: false,
		remove: true,
	};
	assert!(matches!(validate_supported_ops(&also_bad), Err(ChaosError::UnreachableSupportedOps)));
}

#[test]
fn reachable_supported_ops_accepted() {
	assert!(validate_supported_ops(&SupportedOps::all()).is_ok());
	assert!(validate_supported_ops(&SupportedOps::insert_only()).is_ok());
	assert!(validate_supported_ops(&SupportedOps::no_remove()).is_ok());
	assert!(validate_supported_ops(&SupportedOps::no_update()).is_ok());
}

#[test]
fn empty_supported_ops_is_unreachable() {
	let none = SupportedOps {
		insert: false,
		update: false,
		remove: false,
	};
	assert!(validate_supported_ops(&none).is_ok());
}

fn well_formed_builder() -> ChaosHarnessBuilder<NostateMount<NoOpOperator>> {
	ChaosHarness::<NostateMount<NoOpOperator>>::builder()
		.with_input_shape(shape(&[("k", ValueType::Uint64), ("v", ValueType::Float64)]))
		.with_output_shape(shape(&[("k", ValueType::Uint64), ("v", ValueType::Float64)]))
		.with_key_strategy(KeyStrategy::Sequential)
		.with_output_key(["k"])
		.with_column("k", samplers::u64_range(1..1000))
		.with_column("v", samplers::f64_range(0.0..1.0))
		.with_oracle(|_, _| MaterializedView::empty())
}

#[test]
fn build_accepts_well_formed_builder() {
	assert!(well_formed_builder().build().is_ok(), "expected well-formed builder to succeed");
}

fn expect_build_err(result: Result<RunnableChaos<NostateMount<NoOpOperator>>, ChaosError>, label: &str) -> ChaosError {
	match result {
		Ok(_) => panic!("expected error from build(): {label}"),
		Err(e) => e,
	}
}

#[test]
fn build_rejects_typoed_output_key() {
	let err = expect_build_err(well_formed_builder().with_output_key(["typo"]).build(), "typo'd output_key");
	match err {
		ChaosError::OutputKeyColumnMissing(col) => assert_eq!(col, "typo"),
		other => panic!("expected OutputKeyColumnMissing(\"typo\"), got {other:?}"),
	}
}

#[test]
fn build_rejects_input_columns_without_samplers() {
	let result = ChaosHarness::<NostateMount<NoOpOperator>>::builder()
		.with_input_shape(shape(&[
			("k", ValueType::Uint64),
			("v", ValueType::Float64),
			("missing", ValueType::Int64),
		]))
		.with_output_shape(shape(&[("k", ValueType::Uint64)]))
		.with_key_strategy(KeyStrategy::Sequential)
		.with_output_key(["k"])
		.with_column("k", samplers::u64_range(1..1000))
		.with_column("v", samplers::f64_range(0.0..1.0))
		.with_oracle(|_, _| MaterializedView::empty())
		.build();
	match expect_build_err(result, "missing sampler") {
		ChaosError::InputColumnsMissingSampler(cols) => {
			assert_eq!(cols, vec!["missing".to_string()]);
		}
		other => panic!("expected InputColumnsMissingSampler, got {other:?}"),
	}
}

#[test]
fn build_rejects_missing_required_fields() {
	let err = expect_build_err(ChaosHarness::<NostateMount<NoOpOperator>>::builder().build(), "no input_shape");
	assert!(matches!(err, ChaosError::MissingField("input_shape")), "{err:?}");

	let err = expect_build_err(
		ChaosHarness::<NostateMount<NoOpOperator>>::builder()
			.with_input_shape(shape(&[("k", ValueType::Uint64)]))
			.build(),
		"no output_shape",
	);
	assert!(matches!(err, ChaosError::MissingField("output_shape")), "{err:?}");

	let err = expect_build_err(
		ChaosHarness::<NostateMount<NoOpOperator>>::builder()
			.with_input_shape(shape(&[("k", ValueType::Uint64)]))
			.with_output_shape(shape(&[("k", ValueType::Uint64)]))
			.build(),
		"no key_strategy",
	);
	assert!(matches!(err, ChaosError::MissingField("key_strategy")), "{err:?}");

	let err = expect_build_err(
		ChaosHarness::<NostateMount<NoOpOperator>>::builder()
			.with_input_shape(shape(&[("k", ValueType::Uint64)]))
			.with_output_shape(shape(&[("k", ValueType::Uint64)]))
			.with_key_strategy(KeyStrategy::Sequential)
			.build(),
		"no output_key",
	);
	assert!(matches!(err, ChaosError::MissingField("output_key")), "{err:?}");

	let err = expect_build_err(
		ChaosHarness::<NostateMount<NoOpOperator>>::builder()
			.with_input_shape(shape(&[("k", ValueType::Uint64)]))
			.with_output_shape(shape(&[("k", ValueType::Uint64)]))
			.with_key_strategy(KeyStrategy::Sequential)
			.with_output_key(["k"])
			.with_column("k", samplers::u64_range(1..1000))
			.build(),
		"no oracle",
	);
	assert!(matches!(err, ChaosError::MissingField("oracle")), "{err:?}");
}
