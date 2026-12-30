// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId};
use reifydb_rql_plan::nodes::SeriesScanNode;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::compiler::{CompileOperator, FlowCompiler};

pub(crate) struct SeriesScanCompiler {
	pub series_scan: SeriesScanNode,
}

impl From<SeriesScanNode> for SeriesScanCompiler {
	fn from(series_scan: SeriesScanNode) -> Self {
		Self {
			series_scan,
		}
	}
}

impl CompileOperator for SeriesScanCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let series = self.series_scan.source.def();
		let time_domain = series.time.domain();
		let series_id = series.id;
		compiler.add_node(
			txn,
			OperatorDef::SourceSeries {
				series: series_id,
				time_domain,
			},
		)
	}
}
