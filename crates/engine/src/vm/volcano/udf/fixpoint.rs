// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, mem::take};

use reifydb_rql_evaluate::{
	error::{EvaluateError, typing_cycle_of},
	stack::widen_integers,
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::value_type::type_spec::TypeSpec};

use crate::error::EngineError;

const BRANCHES_DIFFER: &str = "RUNTIME_012";
const FIXPOINT_ROUNDS: usize = 8;

struct TypingFrame {
	name: String,
	assumed: Option<TypeSpec>,
	recursed: bool,
}

thread_local! {
	static TYPING: RefCell<Vec<TypingFrame>> = const { RefCell::new(Vec::new()) };
}

fn assumed_type(name: &str) -> Option<Result<TypeSpec, ValueError>> {
	TYPING.with(|typing| {
		let mut typing = typing.borrow_mut();
		let frame = typing.iter_mut().rev().find(|frame| frame.name == name)?;
		frame.recursed = true;
		Some(match &frame.assumed {
			Some(assumed) => Ok(assumed.clone()),
			None => Err(EvaluateError::TypingCycle {
				name: name.to_string(),
			}
			.into()),
		})
	})
}

fn assume(assumed: &TypeSpec) -> bool {
	TYPING.with(|typing| match typing.borrow_mut().last_mut() {
		Some(frame) => {
			frame.assumed = Some(assumed.clone());
			take(&mut frame.recursed)
		}
		None => false,
	})
}

pub(crate) fn in_fixpoint(name: &str) -> bool {
	TYPING.with(|typing| typing.borrow().last().is_some_and(|frame| frame.name == name && frame.assumed.is_some()))
}

pub(crate) fn typed_once(
	name: &str,
	fragment: &Fragment,
	mut infer: impl FnMut() -> Result<TypeSpec, ValueError>,
) -> Result<TypeSpec, ValueError> {
	if let Some(assumed) = assumed_type(name) {
		return assumed;
	}
	enter_frame(name);
	let result = settle(name, fragment, &mut infer);
	leave_frame();
	result
}

fn enter_frame(name: &str) {
	TYPING.with(|typing| {
		typing.borrow_mut().push(TypingFrame {
			name: name.to_string(),
			assumed: None,
			recursed: false,
		})
	});
}

fn leave_frame() {
	TYPING.with(|typing| typing.borrow_mut().pop());
}

fn settle(
	name: &str,
	fragment: &Fragment,
	infer: &mut impl FnMut() -> Result<TypeSpec, ValueError>,
) -> Result<TypeSpec, ValueError> {
	let refuse = |reason: &str| -> ValueError {
		EngineError::ReturnTypeRequired {
			name: name.to_string(),
			reason: reason.to_string(),
			fragment: fragment.clone(),
		}
		.into()
	};
	let mut current = match infer() {
		Err(error) if typing_cycle_of(&error) == Some(name) => {
			return Err(refuse("a call to itself on every path"));
		}
		other => other?,
	};
	for _ in 0..FIXPOINT_ROUNDS {
		if !assume(&current) {
			return Ok(current);
		}
		let arms = match infer() {
			Err(error) if error.0.code == BRANCHES_DIFFER => {
				return Err(refuse("a call to itself whose arms never agree"));
			}
			other => other?,
		};
		let Some(next) = widen_integers(&current, &arms) else {
			return Err(refuse("a call to itself whose arms never agree"));
		};
		if next == current {
			return Ok(current);
		}
		current = next;
	}
	Err(refuse("a call to itself whose type never settles"))
}
