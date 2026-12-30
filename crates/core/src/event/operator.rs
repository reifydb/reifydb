// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;

use reifydb_model::{
	common::{OperatorClass, WindowRequirements},
	flow::parameter::DeclaredParameter,
};
use reifydb_value::value::constraint::TypeConstraint;

use crate::define_event;

#[derive(Debug, Clone)]
pub struct OperatorColumn {
	pub name: String,

	pub field_type: TypeConstraint,

	pub description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorShim {
	Native,
	ExternC,
	Wasm,
}

impl OperatorShim {
	pub const fn as_str(self) -> &'static str {
		match self {
			OperatorShim::Native => "native",
			OperatorShim::ExternC => "extern_c",
			OperatorShim::Wasm => "wasm",
		}
	}
}

define_event! {

	pub struct OperatorLoadedEvent {

		pub operator: String,

		pub library_path: PathBuf,

		pub shim: OperatorShim,

		pub abi: Option<u64>,

		pub version: String,

		pub description: String,

		pub parameters: Vec<DeclaredParameter>,

		pub input: Vec<OperatorColumn>,

		pub output: Vec<OperatorColumn>,

		pub capabilities: u32,

		pub class: OperatorClass,

		pub window: WindowRequirements,
	}
}
