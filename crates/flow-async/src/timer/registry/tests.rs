// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn operator(id: u64) -> OperatorId {
	OperatorId(id)
}

fn flow(id: u64) -> FlowId {
	FlowId(id)
}

fn armed(operator_id: u64, millis: i64) -> TimerDue {
	TimerDue {
		operator_id: operator(operator_id),
		due: DateTime::from_millis(millis),
	}
}

fn entries(registry: &TimerRegistry, flow: FlowId) -> Vec<TimerDue> {
	let Some(operators) = registry.flows.get(&flow) else {
		return Vec::new();
	};
	let mut held: Vec<TimerDue> = operators
		.iter()
		.map(|(operator_id, due)| TimerDue {
			operator_id: *operator_id,
			due: *due,
		})
		.collect();
	held.sort();
	held
}

fn due_before(registry: &mut TimerRegistry, armed: Vec<TimerDue>, flow: FlowId, millis: i64) -> Vec<TimerDue> {
	let mut found = registry.due_before(armed, flow, DateTime::from_millis(millis));
	found.sort();
	found
}

#[test]
fn folding_an_arm_keeps_the_earliest_instant_for_an_operator() {
	let mut registry = TimerRegistry::default();

	due_before(&mut registry, vec![armed(1, 9_000), armed(1, 5_000)], flow(1), 0);
	due_before(&mut registry, vec![armed(2, 5_000), armed(2, 9_000)], flow(1), 0);

	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 5_000), armed(2, 5_000)]);
}

#[test]
fn a_folded_arm_stays_armed_until_it_is_due() {
	let mut registry = TimerRegistry::default();

	assert!(due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0).is_empty());

	assert_eq!(due_before(&mut registry, Vec::new(), flow(1), 5_000), vec![armed(1, 5_000)]);
}

#[test]
fn an_entry_beyond_the_flow_watermark_is_withheld_but_kept() {
	let mut registry = TimerRegistry::default();

	assert!(due_before(&mut registry, vec![armed(1, 9_000)], flow(1), 5_000).is_empty());

	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 9_000)]);
}

#[test]
fn an_entry_exactly_at_the_flow_watermark_is_due() {
	let mut registry = TimerRegistry::default();

	assert_eq!(due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 5_000), vec![armed(1, 5_000)]);
}

#[test]
fn an_operator_past_the_flow_watermark_is_withheld_while_a_sibling_fires() {
	let mut registry = TimerRegistry::default();

	let found = due_before(&mut registry, vec![armed(1, 5_000), armed(2, 9_000)], flow(1), 5_000);

	assert_eq!(found, vec![armed(1, 5_000)]);
	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 5_000), armed(2, 9_000)]);
}

#[test]
fn one_flow_never_surfaces_another_flows_operators() {
	let mut registry = TimerRegistry::default();

	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);
	due_before(&mut registry, vec![armed(2, 5_000)], flow(2), 0);

	assert_eq!(due_before(&mut registry, Vec::new(), flow(1), 5_000), vec![armed(1, 5_000)]);
	assert_eq!(due_before(&mut registry, Vec::new(), flow(2), 5_000), vec![armed(2, 5_000)]);
}

#[test]
fn a_flow_that_has_never_armed_anything_yields_no_candidates() {
	let mut registry = TimerRegistry::default();

	assert!(due_before(&mut registry, Vec::new(), flow(1), 5_000).is_empty());
	assert_eq!(entries(&registry, flow(1)), Vec::new());
}

#[test]
fn refresh_overwrites_an_entry_with_its_next_instant() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);

	registry.refresh(flow(1), operator(1), Some(armed(1, 9_000)));

	assert!(due_before(&mut registry, Vec::new(), flow(1), 5_000).is_empty());
	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 9_000)]);
}

#[test]
fn refresh_with_no_next_timer_drops_the_entry() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);

	registry.refresh(flow(1), operator(1), None);

	assert_eq!(entries(&registry, flow(1)), Vec::new());
}

#[test]
fn rebuild_replaces_a_flows_entries_rather_than_merging_them() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);

	registry.rebuild(flow(1), vec![armed(2, 7_000)]);

	assert_eq!(entries(&registry, flow(1)), vec![armed(2, 7_000)]);
}

#[test]
fn rebuilding_with_nothing_armed_clears_the_flow() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);

	registry.rebuild(flow(1), Vec::new());

	assert_eq!(entries(&registry, flow(1)), Vec::new());
}

#[test]
fn removing_an_operator_leaves_its_siblings_armed() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000), armed(2, 5_000)], flow(1), 0);

	registry.remove_operator(flow(1), operator(1));

	assert_eq!(entries(&registry, flow(1)), vec![armed(2, 5_000)]);
}

#[test]
fn removing_a_flow_drops_every_entry_it_held() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000), armed(2, 5_000)], flow(1), 0);
	due_before(&mut registry, vec![armed(3, 5_000)], flow(2), 0);

	registry.remove_flow(flow(1));

	assert_eq!(entries(&registry, flow(1)), Vec::new());
	assert_eq!(entries(&registry, flow(2)), vec![armed(3, 5_000)], "retiring one flow must spare the rest");
}

#[test]
fn a_stage_that_is_never_applied_leaves_the_registry_untouched() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);

	let mut stage = registry.stage(flow(1));
	assert_eq!(
		stage.due_before(Vec::new(), DateTime::from_millis(5_000)),
		vec![armed(1, 5_000)],
		"the stage must see what the registry held when it was taken"
	);
	stage.refresh(operator(1), None);

	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 5_000)]);
}

#[test]
fn a_stage_folds_arms_only_into_its_own_copy() {
	let registry = TimerRegistry::default();

	let mut stage = registry.stage(flow(1));
	stage.due_before(vec![armed(1, 5_000)], DateTime::from_millis(0));

	assert_eq!(entries(&registry, flow(1)), Vec::new());
}

#[test]
fn applying_a_stage_moves_every_mutation_it_holds_onto_the_registry() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000), armed(2, 5_000)], flow(1), 0);

	let mut stage = registry.stage(flow(1));
	stage.refresh(operator(1), Some(armed(1, 9_000)));
	stage.refresh(operator(2), None);
	registry.apply(stage);

	assert_eq!(entries(&registry, flow(1)), vec![armed(1, 9_000)]);
}

#[test]
fn applying_a_stage_never_reaches_another_flow() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);
	due_before(&mut registry, vec![armed(2, 5_000)], flow(2), 0);

	let mut stage = registry.stage(flow(1));
	stage.refresh(operator(1), None);
	registry.apply(stage);

	assert_eq!(entries(&registry, flow(1)), Vec::new());
	assert_eq!(entries(&registry, flow(2)), vec![armed(2, 5_000)]);
}

#[test]
fn clearing_the_registry_drops_every_flow() {
	let mut registry = TimerRegistry::default();
	due_before(&mut registry, vec![armed(1, 5_000)], flow(1), 0);
	due_before(&mut registry, vec![armed(2, 5_000)], flow(2), 0);

	registry.clear();

	assert_eq!(entries(&registry, flow(1)), Vec::new());
	assert_eq!(entries(&registry, flow(2)), Vec::new());
}
