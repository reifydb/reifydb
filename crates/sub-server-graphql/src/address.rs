// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use percent_encoding::percent_decode_str;
use reifydb_rql_graphql::schema::address::Address;

pub(crate) const GRAPHQL_PATH: &str = "/graphql";

pub(crate) fn address_of(path: &str) -> Address {
	match path.strip_prefix(GRAPHQL_PATH).and_then(|rest| rest.strip_prefix('/')) {
		Some(rest) => {
			let parts = rest.split('/').map(|part| percent_decode_str(part).decode_utf8_lossy());
			Address::Namespace(parts.collect::<Vec<_>>().join("::"))
		}
		None => Address::Everything,
	}
}
