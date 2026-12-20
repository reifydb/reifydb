// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rand::{RngExt, SeedableRng, rngs::StdRng};

use crate::scenario::query::{NamedQuery, OperationKind, QueryTemplate};

#[test]
fn fixed_template_ignores_rng_scale_and_sequence() {
	let template = QueryTemplate::Fixed("MAP 1".to_string());
	let mut rng = StdRng::seed_from_u64(1);

	assert_eq!(template.render(&mut rng, 10_000, 7), "MAP 1");
	assert_eq!(template.render(&mut rng, 0, 0), "MAP 1");
}

#[test]
fn parameterized_template_replays_identically_from_the_same_seed() {
	let template = QueryTemplate::Parameterized(|rng, scale| {
		format!("from bench::users filter id == {}", rng.random_range(0..scale))
	});

	let render_all = |seed: u64| {
		let mut rng = StdRng::seed_from_u64(seed);
		(0..5).map(|_| template.render(&mut rng, 1_000, 0)).collect::<Vec<String>>()
	};

	assert_eq!(render_all(42), render_all(42));
	assert_ne!(render_all(42), render_all(43));
}

#[test]
fn parameterized_template_actually_varies_within_a_run() {
	let template = QueryTemplate::Parameterized(|rng, scale| format!("{}", rng.random_range(0..scale)));

	let mut rng = StdRng::seed_from_u64(7);
	let rendered: Vec<String> = (0..20).map(|_| template.render(&mut rng, 1_000_000, 0)).collect();

	assert!(rendered.iter().any(|value| value != &rendered[0]));
}

#[test]
fn sequential_template_follows_the_supplied_sequence() {
	let template = QueryTemplate::Sequential(|sequence| format!("INSERT bench::t [{{ id: {} }}]", sequence));
	let mut rng = StdRng::seed_from_u64(1);

	assert_eq!(template.render(&mut rng, 0, 0), "INSERT bench::t [{ id: 0 }]");
	assert_eq!(template.render(&mut rng, 0, 41), "INSERT bench::t [{ id: 41 }]");
}

#[test]
fn only_parameterized_templates_are_non_deterministic() {
	assert!(QueryTemplate::Fixed("MAP 1".to_string()).is_deterministic());
	assert!(QueryTemplate::Sequential(|sequence| sequence.to_string()).is_deterministic());
	assert!(!QueryTemplate::Parameterized(|_, _| String::new()).is_deterministic());
}

#[test]
fn constructors_tag_the_execution_path() {
	assert_eq!(NamedQuery::query("a", QueryTemplate::Fixed("MAP 1".to_string())).kind, OperationKind::Query);
	assert_eq!(
		NamedQuery::command("b", QueryTemplate::Fixed("INSERT bench::t [{ id: 1 }]".to_string())).kind,
		OperationKind::Command
	);
}
