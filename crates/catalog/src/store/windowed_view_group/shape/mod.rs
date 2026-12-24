// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use reifydb_macro::catalog_shape;
use reifydb_model::interface::catalog::id::object::ViewId;
use reifydb_value::value::blob::Blob;

catalog_shape! {
	pub(crate) windowed_view_group {
		id: u64,
		namespace: u64,
		name: utf8,
		flow: u64,
		members: blob,
	}

	pub(crate) windowed_view_group_namespace {
		id: u64,
		name: utf8,
	}
}

pub(crate) fn serialize_members(members: &[ViewId]) -> Blob {
	let ids: Vec<u64> = members.iter().map(|member| member.0).collect();
	Blob::from(to_allocvec(&ids).expect("postcard serialization of a u64 list is total"))
}

pub(crate) fn deserialize_members(blob: &Blob) -> Vec<ViewId> {
	let ids: Vec<u64> = from_bytes(blob.as_bytes()).expect("stored windowed view group members must decode");
	ids.into_iter().map(ViewId).collect()
}

#[cfg(test)]
pub mod tests;
