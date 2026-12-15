// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{common::CommitVersion, define_event, interface::catalog::source::Source};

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
