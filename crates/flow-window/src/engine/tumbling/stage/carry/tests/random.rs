// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_model::interface::change::BatchPlace;
use reifydb_value::factory::time::millis;

use super::{
	ADD, BTC, Carried, Counted, DEL, ETH, Emitted, Event, Out, TICK, WINDOW, carried, fold_one, header, held_slot,
	never_sealing, order,
};
use crate::engine::EmitKind;

struct Dice(u64);

impl Dice {
	fn roll(&mut self, below: u64) -> u64 {
		self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
		let mut mixed = self.0;
		mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
		mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
		(mixed ^ (mixed >> 31)) % below
	}
}

#[derive(Default)]
struct Pair {
	windows: BTreeMap<u64, BTreeMap<u64, f64>>,
	high_water: Option<u64>,
	up_to: Option<u64>,
	carry: Option<f64>,
}

#[derive(Default)]
struct Model {
	pairs: BTreeMap<u32, Pair>,
	frozen: BTreeMap<(u32, u64), Out>,
	rows: BTreeMap<u64, (u32, u64, Out)>,
}

fn close_of(entries: &BTreeMap<u64, f64>, running: Option<f64>) -> (Option<Out>, Option<f64>) {
	let sum: f64 = entries.values().sum();
	if sum == 0.0 {
		return (None, running);
	}
	(Some((sum, running)), entries.last_key_value().map(|(_, close)| *close))
}

impl Model {
	fn apply(&mut self, events: &[Event], immutable: Option<u64>) {
		for (op, pair, window, entry, price) in events {
			let known = self.pairs.entry(*pair).or_default();
			if known.up_to.is_some_and(|up_to| *window <= up_to) {
				continue;
			}
			let touched = match *op {
				ADD => {
					known.windows.entry(*window).or_default().insert(*entry, *price);
					true
				}
				DEL => match known.windows.get_mut(window) {
					Some(entries) if !entries.is_empty() => {
						if entries.get(entry) == Some(price) {
							entries.remove(entry);
						}
						true
					}
					_ => false,
				},
			};
			if touched {
				known.high_water = Some(known.high_water.map_or(*window, |high| high.max(*window)));
			}
		}
		let Some(immutable) = immutable else {
			return;
		};
		for (pair, known) in &mut self.pairs {
			let Some(high_water) = known.high_water else {
				continue;
			};
			while let Some((&window, entries)) = known.windows.first_key_value() {
				if high_water - window <= immutable {
					break;
				}
				let (out, running) = close_of(entries, known.carry);
				if let Some(out) = out {
					self.frozen.insert((*pair, window), out);
				}
				known.carry = running;
				known.up_to = Some(window);
				known.windows.pop_first();
			}
		}
	}

	fn expected(&self) -> BTreeMap<(u32, u64), Out> {
		let mut view = self.frozen.clone();
		for (pair, known) in &self.pairs {
			let mut running = known.carry;
			for (window, entries) in &known.windows {
				let (out, next) = close_of(entries, running);
				if let Some(out) = out {
					view.insert((*pair, *window), out);
				}
				running = next;
			}
		}
		view
	}

	fn sink(&mut self, emitted: &[Emitted], step: &str) -> BTreeMap<(u32, u64), Out> {
		for (row, pair, window, value, prior, kind, _) in emitted {
			match kind {
				EmitKind::Insert => {
					let taken = self.rows.insert(*row, (*pair, *window, *value));
					assert!(taken.is_none(), "{step}: row {row} was inserted twice");
				}
				EmitKind::Update => {
					let known = self.rows.get_mut(row).unwrap_or_else(|| {
						panic!(
							"{step}: window {window} of pair {pair} updates row {row}, which no sink holds"
						)
					});
					assert_eq!(
						(known.0, known.1),
						(*pair, *window),
						"{step}: row {row} moved to another window"
					);
					assert_eq!(
						*prior,
						Some(known.2),
						"{step}: window {window} of pair {pair} names a prior no sink holds"
					);
					known.2 = *value;
				}
				EmitKind::Remove => {
					let known = self.rows.remove(row);
					assert_eq!(
						known,
						Some((*pair, *window, *value)),
						"{step}: window {window} of pair {pair} withdraws a row no sink holds"
					);
				}
			}
		}
		let mut view = BTreeMap::new();
		for (row, (pair, window, value)) in &self.rows {
			let twice = view.insert((*pair, *window), *value);
			assert!(
				twice.is_none(),
				"{step}: window {window} of pair {pair} owns row {row} and another row"
			);
		}
		view
	}
}

fn batch(dice: &mut Dice, model: &Model, base: u64, spread: u64) -> Vec<Event> {
	let mut events = Vec::new();
	for _ in 0..1 + dice.roll(5) {
		let pair = [BTC, ETH][dice.roll(2) as usize];
		let window = base + dice.roll(spread);
		let entry = 1 + dice.roll(3);
		if dice.roll(4) > 0 {
			events.push((ADD, pair, window, entry, dice.roll(4) as f64));
			continue;
		}
		let held = model
			.pairs
			.get(&pair)
			.and_then(|known| known.windows.get(&window))
			.and_then(|entries| entries.get(&entry))
			.copied();
		let price = match held {
			Some(price) if dice.roll(3) > 0 => price,
			_ => dice.roll(4) as f64,
		};
		events.push((DEL, pair, window, entry, price));
	}
	events
}

fn run(seed: u64, mut members: [Carried; 1], immutable: Option<u64>, spread: u64) {
	let mut node = Counted::default();
	let mut dice = Dice(seed);
	let mut model = Model::default();
	for step in 0..300u64 {
		let events = batch(&mut dice, &model, step / 8, spread);
		let name = format!("seed {seed} step {step} {events:?}");
		let emitted = fold_one(&mut node, &mut members, &events);
		model.apply(&events, immutable);
		let view = model.sink(&emitted, &name);
		assert_eq!(
			view,
			model.expected(),
			"{name}: the sink holds rows a fold of every window in order would not give"
		);
		for (pair, known) in &model.pairs {
			let mut carry = known.carry;
			for window in known.windows.keys() {
				let slot = held_slot(&mut node, &mut members, *pair, *window).unwrap_or_else(|| {
					panic!("{name}: window {window} of pair {pair} lost its slot")
				});
				assert_eq!(
					slot.extra.carry_in, carry,
					"{name}: window {window} of pair {pair} stores a carry in the window before it never stored"
				);
				carry = slot.extra.carry_out;
			}
			if immutable.is_some() && known.high_water.is_some() {
				let header = header(&mut node, *pair, TICK);
				assert_eq!(
					(header.immutable_up_to, header.immutable_carry),
					(known.up_to.map(order), known.carry),
					"{name}: pair {pair} folded another window or another carry than the span allows"
				);
			}
		}
	}
}

#[test]
fn random_batches_leave_every_window_with_the_close_before_it_however_the_rows_arrive() {
	// Without a full walk from the earliest changed window, a late, gapped or retracted row leaves a stale carry.
	for seed in 1..=6 {
		run(seed, [carried(TICK, 1)], None, 10);
	}
}

#[test]
fn random_batches_on_a_never_sealing_member_fold_exactly_the_windows_past_the_span() {
	// Without the carries of the walk, a window folded in the batch that changed it freezes a stale carry.
	for seed in 1..=6 {
		run(seed, [never_sealing(TICK, millis(2 * WINDOW))], Some(2), 6);
	}
}

#[test]
fn a_window_opened_in_a_gap_of_a_cell_with_no_section_is_still_listed_after_the_flush() {
	// Without the dirty mark of the chain write, the cell is never rewritten and the opened window is unlisted.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	fold_one(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)]);
	fold_one(&mut node, &mut members, &[(ADD, BTC, 2, 1, 12.0)]);
	let pushed = fold_one(&mut node, &mut members, &[(DEL, BTC, 9, 1, 1.0)]);
	assert!(pushed.is_empty(), "precondition: the retraction of a window that never opened changes nothing");
	assert_eq!(
		header(&mut node, BTC, TICK).starts,
		[order(0), order(2)],
		"precondition: the retraction must push the section out, or the chain write below is not the only cell write"
	);

	let opened = fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 1, 11.0)]);
	assert_eq!(opened[0].3, (11.0, Some(10.0)));

	assert_eq!(header(&mut node, BTC, TICK).starts, [order(0), order(1), order(2)]);
	let late = fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 2, 11.5)]);
	let values: Vec<Out> = late.iter().map(|row| row.3).collect();
	assert_eq!(values, vec![(22.5, Some(10.0)), (12.0, Some(11.5))]);
}

fn real_rows(dice: &mut Dice, live: &mut Vec<(u32, u64, u64, f64)>, step: u64) -> Vec<Event> {
	(0..1 + dice.roll(6))
		.map(|index| {
			if dice.roll(3) == 0 && !live.is_empty() {
				let recent = live.len() - 1 - dice.roll(live.len().min(6) as u64) as usize;
				let (pair, window, entry, price) = live.remove(recent);
				return (DEL, pair, window, entry, price);
			}
			let pair = [BTC, ETH][dice.roll(2) as usize];
			let row = (pair, step / 8 + dice.roll(6), step * 10 + index, dice.roll(4) as f64);
			live.push(row);
			(ADD, row.0, row.1, row.2, row.3)
		})
		.collect()
}

#[test]
fn a_change_cut_into_batches_freezes_its_windows_only_after_its_last_batch() {
	// A window frozen between two batches of one change loses the rows of the next batch.
	for (size, seed) in [1, 2, 3].into_iter().flat_map(|size| (1..=6).map(move |seed| (size, seed))) {
		let mut node = Counted::default();
		let mut members = [never_sealing(TICK, millis(2 * WINDOW))];
		let mut dice = Dice(seed);
		let mut model = Model::default();
		let mut live: Vec<(u32, u64, u64, f64)> = Vec::new();
		for step in 0..300u64 {
			let events = real_rows(&mut dice, &mut live, step);
			let name = format!("size {size} seed {seed} step {step} {events:?}");
			let mut batches: Vec<&[Event]> = events.chunks(size).collect();
			if step % 2 == 0 {
				batches.insert(0, &[]);
			}
			let count = batches.len();
			let mut view = BTreeMap::new();
			for (index, events) in batches.into_iter().enumerate() {
				members[0].store.inner.set_batch_place(BatchPlace {
					continues: index > 0,
					more: index + 1 < count,
				});
				view = model.sink(&fold_one(&mut node, &mut members, events), &name);
			}
			model.apply(&events, Some(2));
			assert_eq!(view, model.expected(), "{name}: the cut change left other rows than the whole one");
		}
	}
}
