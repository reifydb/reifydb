// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod oracle;

use reifydb_model::common::{OnEmpty, WindowKind, WindowSize};
use reifydb_testing::chaos::{
	corpus::Corpus,
	fuzz::{pick, run_reported, split},
	operator::{drive as driver, scenario::Scenario, workload::Workload},
};
use reifydb_value::value::duration::Duration;

use crate::{
	framework::{
		fuzz,
		harness::Harness,
		workload::{SlottedWindowWorkload, WindowRow, WindowWorkload},
	},
	operators::window::{WindowSpec, build_immutable, grid::Fold, rolling::oracle::Oracle},
};

const SIZE_SECS: [u64; 6] = [1, 5, 15, 30, 60, 120];

#[derive(Debug, Clone)]
pub struct Params {
	pub size_secs: u64,
	pub drop_secs: u64,
	pub groups: i32,
	pub steps: u32,
	pub batch_max: u32,
	pub coord_span_ms: u64,
	pub remove_pct: u32,
	pub update_pct: u32,
	pub seal_pct: u32,
}

pub fn drive(seed: u64, params: Params) -> Corpus {
	drive_folded(seed, params, Fold::Sum)
}

/// The rolling family under a different fold.
/// Min and max fold only under immutable, never by drop alone, otherwise they stay invertible.
pub fn drive_folded(seed: u64, params: Params, fold: Fold) -> Corpus {
	let workload = WindowWorkload {
		groups: params.groups,
		coord_span_ms: params.coord_span_ms,
	};
	drive_with(seed, params, fold, &workload, None)
}

pub fn drive_slotted(seed: u64, params: Params, fold: Fold, grain_ms: u64, immutable_ms: Option<u64>) -> Corpus {
	let workload = SlottedWindowWorkload {
		inner: WindowWorkload {
			groups: params.groups,
			coord_span_ms: params.coord_span_ms,
		},
		grain_ms,
	};
	drive_with(seed, params, fold, &workload, immutable_ms)
}

fn drive_with<W: Workload<Row = WindowRow>>(
	seed: u64,
	params: Params,
	fold: Fold,
	workload: &W,
	immutable_ms: Option<u64>,
) -> Corpus {
	let size_ms = params.size_secs * 1_000;
	let drop_ms = params.drop_secs * 1_000;

	let spec = WindowSpec {
		kind: WindowKind::Rolling {
			size: WindowSize::Duration(Duration::from_seconds(params.size_secs as i64).unwrap()),
			lag: None,
			pane: None,
			on_empty: OnEmpty::Remove,
		},
		group_by: "g",
		aggregations: fold.rql(),
		drop: Some(Duration::from_seconds(params.drop_secs as i64).unwrap()),
	};

	let immutable = immutable_ms.map(|ms| Duration::from_milliseconds(ms as i64).unwrap());
	let mut harness = Harness::new(|runtime| build_immutable(&spec, immutable, runtime));
	let mut model = Oracle::new(size_ms, drop_ms).with_fold(fold).with_immutable(immutable_ms);

	driver::drive(
		seed,
		Scenario::windowed(
			params.steps,
			params.batch_max,
			params.coord_span_ms,
			params.coord_span_ms + size_ms + drop_ms + 10_000,
		)
		.with_mix(params.remove_pct, params.update_pct, params.seal_pct),
		&mut harness,
		workload,
		&mut model,
	)
	.assert_clean()
	.corpus
}

pub fn random_params(seed: u64) -> (u64, Params) {
	let (mut rng, sequence_seed) = split(seed);
	let size_secs = pick(&mut rng, &SIZE_SECS);
	let drop_secs = fuzz::drop_secs(&mut rng, size_secs);
	let coord_span_ms = fuzz::coord_span_ms(&mut rng, size_secs);
	let mix = fuzz::mix(&mut rng);
	let params = Params {
		size_secs,
		drop_secs,
		groups: mix.groups,
		steps: mix.steps,
		batch_max: mix.batch_max,
		coord_span_ms,
		remove_pct: mix.remove_pct,
		update_pct: mix.update_pct,
		seal_pct: mix.seal_pct,
	};
	(sequence_seed, params)
}

pub fn drive_random(seed: u64) {
	let (sequence_seed, params) = random_params(seed);
	let run = params.clone();
	run_reported("window_rolling_random_chaos", sequence_seed, &params, || {
		drive(sequence_seed, run);
	});
}
