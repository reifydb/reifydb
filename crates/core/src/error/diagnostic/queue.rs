// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment, value::partition::Partition};

use crate::interface::catalog::id::buffer::QueueId;

pub fn counter_underflow(
	queue: QueueId,
	partition: Partition,
	counter: &'static str,
	current: u64,
	delta: u64,
) -> Diagnostic {
	Diagnostic {
		code: "QUEUE_006".to_string(),
		rql: None,
		message: format!(
			"queue counter underflow: queue {} partition {} counter {} holds {} and cannot be lowered by {}",
			queue.0, partition.0, counter, current, delta
		),
		column: None,
		fragment: Fragment::None,
		label: Some("queue counter underflow".to_string()),
		help: Some("The stored queue counters no longer match the item states they count".to_string()),
		notes: vec![
			format!("queue: {}", queue.0),
			format!("partition: {}", partition.0),
			format!("counter: {}", counter),
			format!("current: {}", current),
			format!("delta: {}", delta),
		],
		cause: None,
		operator_chain: None,
	}
}
