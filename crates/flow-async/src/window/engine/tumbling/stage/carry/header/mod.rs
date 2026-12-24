// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug};

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_macro::operator_state;
use reifydb_model::{interface::catalog::flow::OperatorId, metrics::heap::HeapSize};

use crate::window::engine::tumbling::stage::{
	Stage,
	carry::{Carry, CarrySlot, chain::Chain},
};

impl<C, O> Stage for Carry<C, O>
where
	C: Clone + Debug + StateCodec + HeapSize,
	O: Clone + Debug + StateCodec + HeapSize,
{
	type Extra = CarrySlot<C, O>;
	type Carry = C;
	type Headers = Vec<Header<C>>;

	fn chain_of(headers: &Vec<Header<C>>, member: OperatorId) -> Chain<C> {
		match headers.iter().find(|header| header.member == member) {
			Some(header) => {
				let mut starts = Vec::with_capacity(header.starts.len() + 1);
				starts.extend_from_slice(&header.starts);
				Chain {
					high_water: header.high_water,
					immutable_up_to: header.immutable_up_to,
					immutable_carry: header.immutable_carry.clone(),
					starts,
				}
			}
			None => Chain::default(),
		}
	}

	fn put_chain(headers: &mut Vec<Header<C>>, member: OperatorId, chain: Chain<C>, section: Option<u64>) {
		let header = header_of(headers, member);
		header.high_water = chain.high_water;
		header.immutable_up_to = chain.immutable_up_to;
		header.immutable_carry = chain.immutable_carry;
		header.starts = chain.starts;
		header.starts.retain(|start| Some(*start) != section);
	}

	fn lists(headers: &Vec<Header<C>>, member: OperatorId, start: u64) -> bool {
		headers.iter().any(|header| header.member == member && header.starts.binary_search(&start).is_ok())
	}

	fn list(headers: &mut Vec<Header<C>>, member: OperatorId, start: u64) {
		let header = header_of(headers, member);
		if let Err(at) = header.starts.binary_search(&start) {
			header.starts.insert(at, start);
		}
	}

	fn fold_sealed(headers: &mut Vec<Header<C>>, member: OperatorId, start: u64, extra: &CarrySlot<C, O>) {
		let header = header_of(headers, member);
		header.immutable_up_to = Some(start);
		header.immutable_carry = extra.carry_out.clone();
	}

	fn trim(headers: &mut Vec<Header<C>>, sealed_below: &HashMap<OperatorId, u64>) {
		for header in headers {
			if let Some(below) = sealed_below.get(&header.member) {
				header.starts.retain(|start| start >= below);
			}
		}
	}

	fn lists_any(headers: &Vec<Header<C>>) -> bool {
		headers.iter().any(|header| !header.starts.is_empty())
	}
}

fn header_of<C>(headers: &mut Vec<Header<C>>, member: OperatorId) -> &mut Header<C> {
	let at = match headers.iter().position(|header| header.member == member) {
		Some(at) => at,
		None => {
			headers.push(Header {
				member,
				high_water: None,
				immutable_up_to: None,
				immutable_carry: None,
				starts: Vec::new(),
			});
			headers.len() - 1
		}
	};
	&mut headers[at]
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct Header<C> {
	pub member: OperatorId,
	pub high_water: Option<u64>,
	pub immutable_up_to: Option<u64>,
	pub immutable_carry: Option<C>,
	pub starts: Vec<u64>,
}
