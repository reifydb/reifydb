// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::catalog::source::Source};

use crate::define_event;

#[derive(Debug, Clone)]
pub enum CatalogChangedEventPayload {
	SourceCreated {
		source: Source,
	},
}

define_event! {
	pub struct CatalogChangedEvent {
		pub version: CommitVersion,
		pub payloads: Vec<CatalogChangedEventPayload>,
	}
}
