// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use reifydb_value::value::duration::Duration;

use crate::{
	actor::{
		system::dst::{ActorSystem, StepResult},
		timers::dst::fire_due_timers,
		traits::Directive,
	},
	context::rng::{Rng, rng_bound::RngBound},
};

impl ActorSystem {
	pub fn step(&self) -> StepResult {
		{
			let mut panics = self.inner.init_panics.borrow_mut();
			if let Some((actor_id, payload)) = panics.pop() {
				return StepResult::Panicked {
					actor_id,
					payload,
				};
			}
		}

		{
			let mut panics = self.inner.post_stop_panics.borrow_mut();
			if let Some((actor_id, payload)) = panics.pop() {
				return StepResult::Panicked {
					actor_id,
					payload,
				};
			}
		}

		loop {
			let next = self.next_ready();
			let actor_id = match next {
				Some(actor_id) => actor_id,
				None => return self.step_children(),
			};

			let cell = {
				let actors = self.inner.actors.borrow();
				match actors.get(actor_id) {
					Some(Some(cell)) => cell.clone(),
					_ => continue,
				}
			};

			if !cell.is_alive() || !cell.has_pending() {
				continue;
			}

			let result = catch_unwind(AssertUnwindSafe(|| cell.process_one()));

			match result {
				Ok(Some(Directive::Stop)) => {
					if let Err(payload) = catch_unwind(AssertUnwindSafe(|| cell.post_stop())) {
						self.inner.post_stop_panics.borrow_mut().push((actor_id, payload));
					}
					cell.mark_dead();
					self.inner.alive_count.set(self.inner.alive_count.get() - 1);
					self.release(actor_id);
					return StepResult::Stopped {
						actor_id,
					};
				}
				Ok(Some(_)) => {
					return StepResult::Processed {
						actor_id,
					};
				}
				Ok(None) => {
					continue;
				}
				Err(payload) => {
					if let Err(ps_payload) = catch_unwind(AssertUnwindSafe(|| cell.post_stop())) {
						self.inner.post_stop_panics.borrow_mut().push((actor_id, ps_payload));
					}
					cell.mark_dead();
					self.inner.alive_count.set(self.inner.alive_count.get() - 1);
					self.release(actor_id);
					return StepResult::Panicked {
						actor_id,
						payload,
					};
				}
			}
		}
	}

	fn release(&self, actor_id: usize) {
		let released = self.inner.actors.borrow_mut()[actor_id].take();
		drop(released);
	}

	pub fn advance_time(&self, delta: Duration) {
		let target_nanos = u64::try_from(self.inner.mock_clock.now().to_nanos())
			.expect("mock clock is never before the Unix epoch")
			+ delta.to_std().as_nanos() as u64;

		loop {
			let next_deadline = self.inner.timer_heap.borrow().peek().map(|e| e.deadline_nanos);

			match next_deadline {
				Some(deadline) if deadline <= target_nanos => {
					let now_nanos = u64::try_from(self.inner.mock_clock.now().to_nanos())
						.expect("mock clock is never before the Unix epoch");
					let at = deadline.max(now_nanos);
					self.inner.mock_clock.set_nanos(at);
					fire_due_timers(&self.inner.timer_heap, at);
				}
				_ => break,
			}
		}

		self.inner.mock_clock.set_nanos(target_nanos);

		for child in self.inner.children.borrow().iter() {
			child.advance_time(delta);
		}
	}

	pub fn run_until_idle(&self) {
		loop {
			match self.step() {
				StepResult::Idle => break,
				_ => {}
			}
		}
	}

	pub fn run_until_idle_or_panic(&self) {
		let mut first_panic = None;
		loop {
			match self.step() {
				StepResult::Idle => break,
				StepResult::Panicked {
					payload,
					..
				} => {
					first_panic.get_or_insert(payload);
				}
				_ => {}
			}
		}
		if let Some(payload) = first_panic {
			resume_unwind(payload);
		}
	}

	fn next_ready(&self) -> Option<usize> {
		let mut queue = self.inner.ready_queue.borrow_mut();
		match self.inner.schedule.borrow().as_ref() {
			None => queue.pop_front(),
			Some(_) if queue.is_empty() => None,
			Some(rng) => {
				let len = queue.len();
				queue.remove(Self::pick(rng, len))
			}
		}
	}

	fn pick(rng: &Rng, len: usize) -> usize {
		usize::try_from(rng.infra_u64_inclusive(RngBound::new((len - 1) as u64)))
			.expect("a pick below len fits in usize")
	}

	fn step_children(&self) -> StepResult {
		let mut children: Vec<ActorSystem> = self.inner.children.borrow().clone();
		let schedule = self.inner.schedule.borrow().clone();
		let Some(rng) = schedule else {
			for child in children {
				match child.step() {
					StepResult::Idle => continue,
					other => return other,
				}
			}
			return StepResult::Idle;
		};
		children.retain(|child| child.has_pending());
		while !children.is_empty() {
			let child = children.remove(Self::pick(&rng, children.len()));
			match child.step() {
				StepResult::Idle => continue,
				other => return other,
			}
		}
		StepResult::Idle
	}

	pub fn has_pending(&self) -> bool {
		if !self.inner.ready_queue.borrow().is_empty() {
			return true;
		}
		let children: Vec<ActorSystem> = self.inner.children.borrow().clone();
		children.iter().any(|child| child.has_pending())
	}

	pub fn alive_count(&self) -> usize {
		self.inner.alive_count.get()
	}
}
