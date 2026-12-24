// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;

use crate::key::any::TaggedKey;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delta {
	Set {
		key: TaggedKey,
		bytes: EncodedBytes,
		pre: SetPre,
	},

	Remove {
		key: TaggedKey,
		announce: RemoveAnnounce,
	},
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetPre {
	Unknown,

	Absent,

	Present(EncodedBytes),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveVisibility {
	Silent,

	Announced,

	Unobserved,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoveAnnounce {
	Silent,

	Announced {
		pre: EncodedBytes,
	},

	Unobserved {
		pre: EncodedBytes,
	},
}

impl RemoveAnnounce {
	pub fn announces(&self) -> bool {
		!matches!(self, Self::Silent)
	}

	pub fn visible(&self) -> bool {
		matches!(self, Self::Announced { .. })
	}

	pub fn pre(&self) -> Option<&EncodedBytes> {
		match self {
			RemoveAnnounce::Silent => None,
			RemoveAnnounce::Announced {
				pre,
			}
			| RemoveAnnounce::Unobserved {
				pre,
			} => Some(pre),
		}
	}
}

impl Delta {
	pub fn remove_silent(key: TaggedKey) -> Self {
		Delta::Remove {
			key,
			announce: RemoveAnnounce::Silent,
		}
	}

	pub fn remove_announced(key: TaggedKey, pre: EncodedBytes) -> Self {
		Delta::Remove {
			key,
			announce: RemoveAnnounce::Announced {
				pre,
			},
		}
	}

	pub fn remove_unobserved(key: TaggedKey, pre: EncodedBytes) -> Self {
		Delta::Remove {
			key,
			announce: RemoveAnnounce::Unobserved {
				pre,
			},
		}
	}

	pub fn key(&self) -> &TaggedKey {
		match self {
			Delta::Set {
				key,
				..
			} => key,
			Delta::Remove {
				key,
				..
			} => key,
		}
	}

	pub fn bytes(&self) -> Option<&EncodedBytes> {
		match self {
			Delta::Set {
				bytes,
				..
			} => Some(bytes),
			Delta::Remove {
				..
			} => None,
		}
	}

	pub fn announces(&self) -> bool {
		match self {
			Delta::Set {
				..
			} => true,
			Delta::Remove {
				announce,
				..
			} => announce.announces(),
		}
	}
}
