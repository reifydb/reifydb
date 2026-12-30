// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::{namespace::Namespace, ringbuffer::RingBuffer, series::Series, table::Table};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_value::fragment::Fragment;

use crate::vm::services::Services;

pub(crate) struct TableTarget<'a> {
	pub namespace: &'a Namespace,
	pub table: &'a Table,
	pub fragment: &'a Fragment,
}

pub(crate) struct RingBufferTarget<'a> {
	pub namespace: &'a Namespace,
	pub ringbuffer: &'a RingBuffer,
}

pub(crate) struct SeriesTarget<'a> {
	pub namespace: &'a Namespace,
	pub series: &'a Series,
}

pub(crate) struct WriteExecCtx<'a> {
	pub services: &'a Arc<Services>,
	pub symbols: &'a SymbolTable,
}
