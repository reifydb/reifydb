// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::wal::lsn::Lsn;
use reifydb_flow::analyzer::FlowGraphAnalyzer;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::actor::{
	context::Context,
	system::ActorConfig,
	traits::{Actor, Directive},
};
use reifydb_value::value::duration::Duration;

use crate::control::supervisor::{
	FLOW_STALL_CHECK_INTERVAL_MS, FlowSupervisor, FlowSupervisorMessage, SupervisorState,
};

impl Actor for FlowSupervisor {
	type State = SupervisorState;
	type Message = FlowSupervisorMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		ctx.schedule_once(self.output_watermark_persist, || FlowSupervisorMessage::PersistOutputWatermarks);
		ctx.schedule_once(Duration::from_milliseconds(FLOW_STALL_CHECK_INTERVAL_MS).unwrap(), || {
			FlowSupervisorMessage::CheckStalls
		});
		SupervisorState {
			analyzer: FlowGraphAnalyzer::new(),
			flows: BTreeMap::new(),
			sources: BTreeMap::new(),
			owned_queues: BTreeMap::new(),
			scan_cursor: CommitVersion(0),
			scan_lsn: Lsn::new(0),
			scan_lease: None,
			loading: false,
			start_lsns: BTreeMap::new(),
			last_log_floor_at: self.clock.now(),
			wake_sets: BTreeMap::new(),
			full_wake_armed: false,
			stall_watches: BTreeMap::new(),
			units: BTreeMap::new(),
			joining: false,
			stops_in_flight: 0,
			held_poisons: Vec::new(),
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			FlowSupervisorMessage::Bootstrap {
				scan_from,
				scan_lease,
			} => self.handle_bootstrap(state, ctx, scan_from, scan_lease),
			FlowSupervisorMessage::Wake => self.handle_wake(state, ctx),
			FlowSupervisorMessage::WakeAll => self.handle_wake_all(state),
			FlowSupervisorMessage::PersistOutputWatermarks => self.handle_persist_output_watermarks(ctx),
			FlowSupervisorMessage::CheckStalls => self.handle_check_stalls(state, ctx),
			FlowSupervisorMessage::Reform {
				head,
				dropped,
			} => self.handle_reform(state, head, dropped, ctx),
			FlowSupervisorMessage::RemoveDropped {
				dropped,
			} => self.handle_remove_dropped(dropped),
			FlowSupervisorMessage::Join {
				head,
				joiners,
			} => self.handle_join(state, head, joiners, ctx),
			FlowSupervisorMessage::JoinRecorded {
				head,
				joiners,
			} => self.handle_join_recorded(state, head, joiners, ctx),
			FlowSupervisorMessage::TryJoin => self.try_join(state, ctx),
			FlowSupervisorMessage::Loaded {
				outcome,
			} => self.handle_loaded(state, ctx, outcome),
			FlowSupervisorMessage::Poisoned {
				flows,
				reason,
			} => self.handle_poisoned(state, flows, reason, ctx),
			FlowSupervisorMessage::Stopped => self.handle_stopped(state, ctx),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}
