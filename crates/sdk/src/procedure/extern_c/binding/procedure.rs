// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{shape::RowShape, view::Row};
use reifydb_value::{config::ExtensionParams, params::Params};

use crate::{error::SdkError, procedure::extern_c::binding::context::ExternCProcedureContext};

pub trait ExternCProcedureMetadata {
	const NAME: &'static str;

	const VERSION: &'static str;

	const DESCRIPTION: &'static str;
}

pub trait ExternCProcedure: 'static {
	fn new(params: &ExtensionParams) -> Result<Self, SdkError>
	where
		Self: Sized;

	fn call(&mut self, ctx: &mut ExternCProcedureContext, params: Params)
	-> Result<(RowShape, Vec<Row>), SdkError>;
}

pub trait ExternCProcedureWithMetadata: ExternCProcedure + ExternCProcedureMetadata {}
impl<T> ExternCProcedureWithMetadata for T where T: ExternCProcedure + ExternCProcedureMetadata {}
