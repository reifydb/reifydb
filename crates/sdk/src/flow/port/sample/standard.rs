// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::once, num::NonZeroUsize, ops::Bound};

use crate::flow::port::sample::{PortSample, rounds, sample};

impl PortSample for () {
	fn samples() -> Vec<Self> {
		vec![()]
	}
}

impl PortSample for bool {
	fn samples() -> Vec<Self> {
		vec![false, true]
	}
}

impl PortSample for u32 {
	fn samples() -> Vec<Self> {
		vec![0, 0x0102_0304, u32::MAX]
	}
}

impl PortSample for u64 {
	fn samples() -> Vec<Self> {
		vec![0, 0x0102_0304_0506_0708, u64::MAX]
	}
}

impl PortSample for usize {
	fn samples() -> Vec<Self> {
		vec![0, 0x0102_0304, 7]
	}
}

impl PortSample for NonZeroUsize {
	fn samples() -> Vec<Self> {
		vec![NonZeroUsize::MIN, NonZeroUsize::MIN.saturating_add(255)]
	}
}

impl PortSample for String {
	fn samples() -> Vec<Self> {
		vec![String::new(), "name".to_string(), "\u{e4}\u{20ac}\u{1f980}".to_string()]
	}
}

impl PortSample for &'static str {
	fn samples() -> Vec<Self> {
		vec!["", "name", "\u{e4}\u{20ac}\u{1f980}"]
	}
}

impl PortSample for &'static [u8] {
	fn samples() -> Vec<Self> {
		vec![&[], &[0], &[0xff, 0, 0x80]]
	}
}

impl PortSample for Vec<u8> {
	fn samples() -> Vec<Self> {
		vec![Vec::new(), vec![0], vec![0xff, 0, 0x80]]
	}
}

impl<T: PortSample> PortSample for Vec<T> {
	fn samples() -> Vec<Self> {
		vec![Vec::new(), vec![sample(0)], T::samples()]
	}
}

impl<T: PortSample> PortSample for Option<T> {
	fn samples() -> Vec<Self> {
		once(None).chain(T::samples().into_iter().map(Some)).collect()
	}
}

impl<T: PortSample> PortSample for Bound<T> {
	fn samples() -> Vec<Self> {
		let included = T::samples().into_iter().map(Bound::Included);
		let excluded = T::samples().into_iter().map(Bound::Excluded);
		once(Bound::Unbounded).chain(included).chain(excluded).collect()
	}
}

impl<A: PortSample, B: PortSample> PortSample for (A, B) {
	fn samples() -> Vec<Self> {
		let rounds = rounds(&[A::samples().len(), B::samples().len()]);
		(0..rounds).map(|call| (sample(call), sample(call))).collect()
	}
}
