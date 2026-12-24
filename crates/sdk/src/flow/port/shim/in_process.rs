// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use crate::flow::{
	operator::{MountedOperator, OperatorMetadata, binding::OperatorGuest},
	port::shim::Shim,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InProcess;

impl Shim for InProcess {
	type Guest<M: MountedOperator + OperatorMetadata + 'static> = OperatorGuest<M>;

	fn page(&self) -> NonZeroUsize {
		NonZeroUsize::MAX
	}

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> OperatorGuest<M> {
		OperatorGuest::new(self.page())
	}
}
