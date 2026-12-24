// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod list {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const KIND: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [ID, KIND];
}

pub mod ephemeral {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const CAPACITY: ColumnId = ColumnId(2);
	pub const PENDING: ColumnId = ColumnId(3);
	pub const OVERRUN: ColumnId = ColumnId(4);
	pub const HYDRATING: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, CAPACITY, PENDING, OVERRUN, HYDRATING];
}

pub mod durable {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const OWNER_ID: ColumnId = ColumnId(4);
	pub const VIEW_ID: ColumnId = ColumnId(5);
	pub const CONSUMER_ID: ColumnId = ColumnId(6);
	pub const CONSUMER_IDENTITY: ColumnId = ColumnId(7);
	pub const WORKER: ColumnId = ColumnId(8);
	pub const CONSUMER_SINCE: ColumnId = ColumnId(9);

	pub const ALL: [ColumnId; 9] =
		[ID, NAMESPACE_ID, NAME, OWNER_ID, VIEW_ID, CONSUMER_ID, CONSUMER_IDENTITY, WORKER, CONSUMER_SINCE];
}
