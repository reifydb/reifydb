// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_flow_async::transaction::{LookupAt, LookupVersions, ViewLayers};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::id::object::ViewId,
};

use crate::progress::tracker::{FlowLookupVersions, FlowWaker};

impl LookupVersions for FlowLookupVersions {
	fn view_version(&self, view: ViewId, source: SourceVersion) -> Option<CommitVersion> {
		let producer = *self.tracker.inner.read().lookup_producers.get(&self.flow_id)?.get(&view)?;
		self.tracker.commit_through_source(producer, source)
	}

	fn view_commit_through(&self, view: ViewId, commit: CommitVersion) -> Option<CommitVersion> {
		let producer = *self.tracker.inner.read().lookup_producers.get(&self.flow_id)?.get(&view)?;
		self.tracker.commit_through_commit(producer, commit)
	}

	fn view_read(&self, view: ViewId, source: SourceVersion) -> Option<LookupAt> {
		let progress = self.tracker.inner.read();
		let producer = *progress.lookup_producers.get(&self.flow_id)?.get(&view)?;
		let entry = progress.completion_through_source(producer, source)?;
		if entry.output.reads_inside() && entry.first_source < entry.source && source < entry.source {
			return Some(LookupAt::Layered {
				view,
				base: CommitVersion(entry.commit.0 - 1),
				commit: entry.commit,
				through: source,
			});
		}
		Some(LookupAt::Commit(entry.commit))
	}

	fn view_layers(&self, view: ViewId, commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		let progress = self.tracker.inner.read();
		let producer = *progress.lookup_producers.get(&self.flow_id)?.get(&view)?;
		progress.completion_layers(producer, commit)
	}
}

pub(crate) fn wake(readers: Vec<FlowWaker>) {
	for reader in readers {
		reader.wake();
	}
}
