// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::flow::FlowActorMessage;
use tracing::{Span, info_span, trace_span};

use crate::control::actor::CommitWait;

#[derive(Default)]
pub(crate) struct WaitSpans {
	pub(crate) upstream: Option<Span>,
	pub(crate) bound: Option<Span>,
	pub(crate) load: Option<Span>,
	completion: Option<Span>,
	pub(crate) commit: Option<(CommitWait, Span)>,
}

pub(crate) fn message_kind(message: &FlowActorMessage) -> &'static str {
	match message {
		FlowActorMessage::Drain {
			..
		} => "drain",
		FlowActorMessage::Wake {
			..
		} => "wake",
		FlowActorMessage::TrailingWake {
			..
		} => "trailing_wake",
		FlowActorMessage::Loaded {
			..
		} => "loaded",
		FlowActorMessage::Tick {
			..
		} => "tick",
		FlowActorMessage::TickNow {
			..
		} => "tick_now",
		FlowActorMessage::Sample {
			..
		} => "sample",
		FlowActorMessage::PublishRestoredOutputWatermarks {
			..
		} => "publish_restored_output_watermarks",
		FlowActorMessage::UpdateSources {
			..
		} => "update_sources",
		FlowActorMessage::SliceCommitted {
			..
		} => "slice_committed",
		FlowActorMessage::TickCommitted {
			..
		} => "tick_committed",
		FlowActorMessage::RemoveExpired {
			..
		} => "remove_expired",
		FlowActorMessage::ExpireCommitted {
			..
		} => "expire_committed",
		FlowActorMessage::ForgetScanned {
			..
		} => "forget_scanned",
		FlowActorMessage::RowsScanned {
			..
		} => "rows_scanned",
		FlowActorMessage::CellsScanned {
			..
		} => "cells_scanned",
		FlowActorMessage::CheckpointNow {
			..
		} => "checkpoint_now",
		FlowActorMessage::Stop {
			..
		} => "stop",
	}
}

impl WaitSpans {
	pub(crate) fn begin_upstream(&mut self) {
		self.upstream.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::upstream"));
	}

	pub(crate) fn end_upstream(&mut self) {
		self.upstream = None;
	}

	pub(crate) fn begin_bound(&mut self) {
		self.bound.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::bound"));
	}

	pub(crate) fn end_bound(&mut self) {
		self.bound = None;
	}

	pub(crate) fn begin_load(&mut self) {
		self.load.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::load"));
	}

	pub(crate) fn end_load(&mut self) {
		self.load = None;
	}

	pub(crate) fn begin_completion(&mut self) {
		self.completion.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::completion"));
	}

	pub(crate) fn end_completion(&mut self) {
		self.completion = None;
	}

	pub(crate) fn begin_commit(&mut self, kind: CommitWait) {
		self.commit = Some((kind, info_span!(parent: None, "flow::actor::wait::commit", kind = kind.as_str())));
	}

	pub(crate) fn end_commit(&mut self) {
		self.commit = None;
	}

	pub(crate) fn clear(&mut self) {
		*self = Self::default();
	}
}
