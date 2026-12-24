// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod list {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const PROCEDURE_ID: ColumnId = ColumnId(3);
	pub const NAME: ColumnId = ColumnId(4);
	pub const FORMAT: ColumnId = ColumnId(5);
	pub const KIND: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, PROCEDURE_ID, NAME, FORMAT, KIND];
}

pub mod http {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const PROCEDURE_ID: ColumnId = ColumnId(3);
	pub const NAME: ColumnId = ColumnId(4);
	pub const METHOD: ColumnId = ColumnId(5);
	pub const PATH: ColumnId = ColumnId(6);
	pub const FORMAT: ColumnId = ColumnId(7);

	pub const ALL: [ColumnId; 7] = [ID, NAMESPACE_ID, PROCEDURE_ID, NAME, METHOD, PATH, FORMAT];
}

pub mod grpc {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const PROCEDURE_ID: ColumnId = ColumnId(3);
	pub const NAME: ColumnId = ColumnId(4);
	pub const RPC_NAME: ColumnId = ColumnId(5);
	pub const FORMAT: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, PROCEDURE_ID, NAME, RPC_NAME, FORMAT];
}

pub mod ws {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const PROCEDURE_ID: ColumnId = ColumnId(3);
	pub const NAME: ColumnId = ColumnId(4);
	pub const RPC_NAME: ColumnId = ColumnId(5);
	pub const FORMAT: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, PROCEDURE_ID, NAME, RPC_NAME, FORMAT];
}
