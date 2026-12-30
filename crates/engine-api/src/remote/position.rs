// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::Diagnostic,
	fragment::{Fragment, map::SourceMap},
};

pub fn remap(diagnostic: &mut Diagnostic, map: &SourceMap) {
	let Fragment::Statement {
		range,
		..
	} = &diagnostic.fragment
	else {
		return;
	};
	let target = map
		.inside(range)
		.or_else(|| map.find(range).cloned())
		.or_else(|| map.first_user().cloned())
		.unwrap_or(Fragment::None);
	diagnostic.with_fragment(target);
}
