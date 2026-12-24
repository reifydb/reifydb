// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod change;
pub mod model;
pub mod standard;
pub mod value;

pub trait PortSample: Sized {
	fn samples() -> Vec<Self>;
}

pub fn sample<T>(call: usize) -> T
where
	T: PortSample,
{
	let mut samples = T::samples();
	let position = call % samples.len();
	samples.swap_remove(position)
}

pub fn rounds(counts: &[usize]) -> usize {
	counts.iter().copied().fold(1, usize::max)
}
