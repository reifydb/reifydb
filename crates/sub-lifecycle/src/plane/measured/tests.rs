// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_model::{
	common::CommitVersion,
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
};
use reifydb_runtime::version_epoch::VersionEpoch;
use reifydb_value::value::duration::Duration;

use super::Measured;
use crate::plane::{LifecyclePlane, resolver::FloorSource};

struct NoFloors;

impl FloorSource for NoFloors {
	fn query_done_until(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn lease_min(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn consumer_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}

	fn subscription_position(&self) -> CommitVersion {
		CommitVersion(u64::MAX)
	}
}

fn plane() -> LifecyclePlane {
	LifecyclePlane::new(Arc::new(NoFloors), VersionEpoch::new())
}

struct TwoClassTask {
	runs: Arc<AtomicU64>,
}

impl LifecycleTask for TwoClassTask {
	fn name(&self) -> &'static str {
		"two-class"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		Duration::from_seconds(1).unwrap()
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::RowTtl, LifecycleClass::QueueDoneTtl]
	}

	fn run_slice(&mut self) -> Progress {
		self.runs.fetch_add(1, Ordering::SeqCst);
		Progress::Exhausted
	}
}

#[test]
fn a_slice_records_liveness_for_every_class_the_task_owns() {
	let plane = plane();
	let runs = Arc::new(AtomicU64::new(0));
	let mut task = Measured::new(
		TwoClassTask {
			runs: runs.clone(),
		},
		plane.clone(),
	);

	task.run_slice();

	assert_eq!(runs.load(Ordering::SeqCst), 1, "the wrapped task must still run exactly once");
	assert_eq!(plane.snapshot(LifecycleClass::RowTtl).slices, 1);
	assert_eq!(plane.snapshot(LifecycleClass::QueueDoneTtl).slices, 1);
}

#[test]
fn liveness_alone_never_reports_a_class_as_stuck() {
	let plane = plane();
	let mut task = Measured::new(
		TwoClassTask {
			runs: Arc::new(AtomicU64::new(0)),
		},
		plane.clone(),
	);

	for _ in 0..5 {
		task.run_slice();
	}

	let snapshot = plane.snapshot(LifecycleClass::RowTtl);
	assert_eq!(snapshot.slices, 5, "every slice must be counted");
	assert_eq!(snapshot.stuck_slices, 0, "liveness must not be read as a reclamation of zero");
	assert_eq!(snapshot.work_done, 0, "the wrapper must not invent work it cannot measure");
}

#[test]
fn a_task_owning_no_class_records_nothing() {
	struct Bystander;

	impl LifecycleTask for Bystander {
		fn name(&self) -> &'static str {
			"bystander"
		}

		fn lane(&self) -> LifecycleLane {
			LifecycleLane::Maintenance
		}

		fn interval(&self) -> Duration {
			Duration::from_seconds(1).unwrap()
		}

		fn classes(&self) -> &'static [LifecycleClass] {
			&[]
		}

		fn run_slice(&mut self) -> Progress {
			Progress::Exhausted
		}
	}

	let plane = plane();
	let mut task = Measured::new(Bystander, plane.clone());

	task.run_slice();

	assert!(
		plane.report().iter().all(|(_, snapshot)| snapshot.slices == 0),
		"a task that owns no lifecycle class must leave every class counter untouched"
	);
}
