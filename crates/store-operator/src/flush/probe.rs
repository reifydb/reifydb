// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::wal::lsn::Lsn;
use reifydb_model::interface::catalog::flow::OperatorId;

use crate::flush::FlushProbe;
#[cfg(any(test, feature = "testing"))]
use crate::hooks::Continue;

#[cfg(any(test, feature = "testing"))]
fn crash_on(step: &str, outcome: Continue) {
	if outcome == Continue::Crash {
		panic!("simulated crash at flush {step}");
	}
}

impl FlushProbe {
	pub(crate) fn on_freeze(&self) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("freeze", hooks.on_freeze());
		}
	}

	#[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
	pub(crate) fn on_apply(&self, through: Option<Lsn>) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("apply", hooks.on_apply(through));
		}
	}

	#[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
	pub(crate) fn on_saved(&self, through: Lsn) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("saved", hooks.on_saved(through));
		}
	}

	pub(crate) fn on_settled(&self) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("settled", hooks.on_settled());
		}
	}

	pub(crate) fn on_released(&self) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("released", hooks.on_released());
		}
	}

	#[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
	pub(crate) fn on_queues_dropped(&self, operator: OperatorId) {
		#[cfg(any(test, feature = "testing"))]
		if let FlushProbe::Testing(hooks) = self {
			crash_on("queues dropped", hooks.on_queues_dropped(operator));
		}
	}
}
