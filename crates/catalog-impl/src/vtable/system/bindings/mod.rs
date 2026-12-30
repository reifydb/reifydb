// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod grpc;
pub mod http;
pub mod list;
pub mod ws;

use reifydb_model::interface::catalog::binding::Binding;
use reifydb_value::value::Value;

pub(crate) fn common_vtable_values(b: &Binding) -> Vec<Value> {
	vec![
		Value::uint64(*b.id),
		Value::uint64(*b.namespace),
		Value::uint64(*b.procedure_id),
		Value::utf8(b.name.as_str()),
	]
}
