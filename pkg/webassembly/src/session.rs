// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

use std::cell::{Cell, RefCell};

use reifydb_value::value::identity::IdentityId;

pub(crate) struct WasmSession {
	token: RefCell<Option<String>>,
	identity: Cell<Option<IdentityId>>,
}

impl WasmSession {
	pub(crate) fn new() -> Self {
		Self {
			token: RefCell::new(None),
			identity: Cell::new(None),
		}
	}

	pub(crate) fn current_identity(&self) -> IdentityId {
		self.identity.get().unwrap_or_else(IdentityId::root)
	}

	pub(crate) fn set(&self, identity: IdentityId, token: String) {
		self.identity.set(Some(identity));
		*self.token.borrow_mut() = Some(token);
	}

	pub(crate) fn clear(&self) {
		self.identity.set(None);
		*self.token.borrow_mut() = None;
	}

	pub(crate) fn take_token(&self) -> Option<String> {
		self.token.borrow().clone()
	}
}
