// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::procedure::{RqlTrigger, RunAs};

use super::*;

mod os_threads;

const ROUNDS: usize = 1000;

fn procedure(id: u64, namespace: u64, variant: VariantRef) -> Procedure {
	Procedure::Rql {
		id: ProcedureId::from_raw(id),
		namespace: NamespaceId(namespace),
		name: format!("procedure_{id}"),
		params: Vec::new(),
		return_type: None,
		body: String::new(),
		trigger: RqlTrigger::Event {
			variant,
		},
		run_as: RunAs::default(),
	}
}
