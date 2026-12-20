// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::scenario::profile::{Profile, Scale, StopCondition, fixed_matrix, scale_label, scaled_matrix};

#[test]
fn scale_labels_stay_readable_at_each_benchmark_size() {
	assert_eq!(scale_label(10_000), "10k");
	assert_eq!(scale_label(100_000), "100k");
	assert_eq!(scale_label(1_000_000), "1m");
}

#[test]
fn scale_label_falls_back_to_the_raw_count_when_not_a_round_number() {
	assert_eq!(scale_label(12_345), "12345");
	assert_eq!(scale_label(1_500_000), "1500k");
}

#[test]
fn scaled_profile_names_encode_both_axes() {
	let profile = Profile::scaled(4, 100_000, StopCondition::Iterations(1));
	assert_eq!(profile.name, "t4_100k");
	assert_eq!(profile.scale.rows(), 100_000);
}

#[test]
fn fixed_profile_reports_zero_rows() {
	let profile = Profile::fixed(8, StopCondition::Iterations(1));
	assert_eq!(profile.name, "t8");
	assert_eq!(profile.scale, Scale::Fixed);
	assert_eq!(profile.scale.rows(), 0);
}

#[test]
fn scaled_matrix_covers_every_thread_and_scale_pair_uniquely() {
	let profiles = scaled_matrix(&[1, 4], &[10_000, 1_000_000], StopCondition::Iterations(1));

	assert_eq!(profiles.len(), 4);
	let mut names: Vec<&str> = profiles.iter().map(|profile| profile.name.as_str()).collect();
	names.sort();
	assert_eq!(names, vec!["t1_10k", "t1_1m", "t4_10k", "t4_1m"]);
}

#[test]
fn fixed_matrix_produces_one_profile_per_thread_count() {
	let profiles = fixed_matrix(&[1, 2], StopCondition::Iterations(1));
	let names: Vec<&str> = profiles.iter().map(|profile| profile.name.as_str()).collect();
	assert_eq!(names, vec!["t1", "t2"]);
}
