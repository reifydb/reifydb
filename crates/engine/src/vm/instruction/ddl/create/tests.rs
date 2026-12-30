// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;

use reifydb_catalog::vtable::system::operator_libary::{OperatorLibrary, OperatorLibraryInfo};
use reifydb_core::event::operator::OperatorShim;
use reifydb_model::{
	common::{OperatorClass, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::flow::{FlowId, OperatorId},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_value::factory::time::secs;

use super::requirements::check_operator_with_requirements;

fn managed_library() -> OperatorLibrary {
	let library = OperatorLibrary::new();
	library.add(OperatorLibraryInfo {
		operator: "managed_probe".to_string(),
		library_path: PathBuf::new(),
		shim: OperatorShim::Native,
		abi: None,
		capabilities: 0,
		parameters: Vec::new(),
		input_columns: Vec::new(),
		output_columns: Vec::new(),
		class: OperatorClass::Managed,
		window: WindowRequirements {
			takes_window: false,
			kinds: &[],
			domain: WindowSizeDomain::Time,
			needs: WindowNeeds::NONE,
		},
	});
	library
}

fn apply_flow(with: ApplyWith) -> FlowDag {
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		OperatorId(1),
		OperatorDef::Apply {
			operator: "managed_probe".to_string(),
			params: Vec::new(),
			with,
		},
	));
	builder.build()
}

#[test]
fn a_managed_apply_without_forget_is_refused_before_any_operator_is_mounted() {
	let library = managed_library();
	let only_drop = ApplyWith {
		drop: Some(WithSpan::Duration(secs(2))),
		..ApplyWith::default()
	};
	let with_forget = ApplyWith {
		forget: Some(secs(2)),
		..ApplyWith::default()
	};

	for with in [ApplyWith::default(), only_drop] {
		let err = check_operator_with_requirements(&apply_flow(with), &library).expect_err("must be refused");
		assert_eq!(err.diagnostic().code, "FLOW_072");
	}
	check_operator_with_requirements(&apply_flow(with_forget), &library).expect("a forget is enough");
}

fn slot_carry_library() -> OperatorLibrary {
	let library = OperatorLibrary::new();
	library.add(OperatorLibraryInfo {
		operator: "managed_probe".to_string(),
		library_path: PathBuf::new(),
		shim: OperatorShim::Native,
		abi: None,
		capabilities: 0,
		parameters: Vec::new(),
		input_columns: Vec::new(),
		output_columns: Vec::new(),
		class: OperatorClass::Windowed,
		window: WindowRequirements {
			takes_window: true,
			kinds: &["tumbling"],
			domain: WindowSizeDomain::Slots,
			needs: WindowNeeds::CLOSE,
		},
	});
	library
}

#[test]
fn a_slot_carry_apply_whose_windows_never_close_is_refused_before_any_operator_is_mounted() {
	// Caught only at mount, the flow would already be stored and fail on every start.
	let library = slot_carry_library();
	let window = WindowKind::Tumbling {
		size: WindowSize::Slots(10),
	};
	let never_closes = ApplyWith {
		windows: Windows::Single(window.clone(), None),
		..ApplyWith::default()
	};
	let with_drop = ApplyWith {
		windows: Windows::Single(window.clone(), None),
		drop: Some(WithSpan::Slots(2)),
		..ApplyWith::default()
	};
	let with_immutable = ApplyWith {
		windows: Windows::Single(window, Some(WithSpan::Slots(3))),
		..ApplyWith::default()
	};

	let err = check_operator_with_requirements(&apply_flow(never_closes), &library).expect_err("must be refused");
	assert_eq!(err.diagnostic().code, "FLOW_101");
	check_operator_with_requirements(&apply_flow(with_drop), &library).expect("a drop is enough");
	check_operator_with_requirements(&apply_flow(with_immutable), &library).expect("an immutable is enough");
}
