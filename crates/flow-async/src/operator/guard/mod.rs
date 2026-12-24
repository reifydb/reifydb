// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::process::abort;

use reifydb_model::interface::{
	catalog::flow::OperatorId,
	change::{Change, Diff},
	flow::OperatorCapability,
};
use tracing::error;

#[derive(Debug, PartialEq, Eq)]
pub enum CapabilityViolation {
	Apply {
		kind: &'static str,
		missing: OperatorCapability,
	},
}

pub fn check_apply(caps: &[OperatorCapability], change: &Change) -> Result<(), CapabilityViolation> {
	for diff in change.diffs.iter() {
		match diff {
			Diff::Insert {
				..
			} if !caps.contains(&OperatorCapability::Insert) => {
				return Err(CapabilityViolation::Apply {
					kind: "insert",
					missing: OperatorCapability::Insert,
				});
			}
			Diff::Update {
				..
			} if !caps.contains(&OperatorCapability::Update) => {
				return Err(CapabilityViolation::Apply {
					kind: "update",
					missing: OperatorCapability::Update,
				});
			}
			Diff::Remove {
				..
			} if !caps.contains(&OperatorCapability::Delete) => {
				return Err(CapabilityViolation::Apply {
					kind: "remove",
					missing: OperatorCapability::Delete,
				});
			}
			_ => {}
		}
	}
	Ok(())
}

pub fn enforce_apply_capabilities(operator_id: OperatorId, caps: &[OperatorCapability], change: &Change) {
	if let Err(CapabilityViolation::Apply {
		kind,
		missing,
	}) = check_apply(caps, change)
	{
		error!(
			operator_id = operator_id.0,
			kind = kind,
			missing_capability = ?missing,
			"operator received {} diff but does not declare the corresponding capability ({:?}); the operator's author did not opt into this change kind. Aborting to prevent undefined behavior.",
			kind,
			missing,
		);
		abort();
	}
}

#[cfg(test)]
mod tests;
