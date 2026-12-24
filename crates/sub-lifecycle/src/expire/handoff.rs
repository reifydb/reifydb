// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::actors::flow::FlowActorMessage;
use reifydb_model::{delta::RemoveVisibility, interface::catalog::id::object::ViewId};

use crate::engine::LifecycleEngine;

pub(crate) enum HandOff {
	Sent,
	Skipped,
}

pub(crate) fn hand_off<E: LifecycleEngine>(
	engine: &E,
	view: ViewId,
	keys: Vec<EncodedKey>,
	visibility: RemoveVisibility,
) -> HandOff {
	let Some(actor) = engine.flow_writers().find(view) else {
		return HandOff::Skipped;
	};
	match actor.send(FlowActorMessage::RemoveExpired {
		keys,
		visibility,
	}) {
		Ok(()) => HandOff::Sent,
		Err(_) => HandOff::Skipped,
	}
}
