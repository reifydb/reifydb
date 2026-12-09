// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::tag::ValueKind;
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

pub fn family_params_default(kind: ValueKind) -> Option<(Precision, Scale)> {
	let ty = match kind {
		ValueKind::Decimal => ValueType::DECIMAL,
		_ => return None,
	};
	Some((ty.precision()?, ty.scale()?))
}
