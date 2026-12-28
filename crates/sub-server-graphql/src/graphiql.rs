// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

const ASSETS: &[Asset] = &[
	Asset {
		name: "babel-C7Ew2ZPn.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/babel-C7Ew2ZPn.js.gz"),
	},
	Asset {
		name: "codicon-DF1abBS2.ttf",
		content_type: "font/ttf",
		gzip: include_bytes!("../assets/codicon-DF1abBS2.ttf.gz"),
	},
	Asset {
		name: "editor.worker-zFlrLIAl.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/editor.worker-zFlrLIAl.js.gz"),
	},
	Asset {
		name: "estree-H_lE-IxV.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/estree-H_lE-IxV.js.gz"),
	},
	Asset {
		name: "graphql-BSKttVMf.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphql-BSKttVMf.js.gz"),
	},
	Asset {
		name: "graphql-BxJiqAUM.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphql-BxJiqAUM.js.gz"),
	},
	Asset {
		name: "graphql-CR2QBYZT.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphql-CR2QBYZT.js.gz"),
	},
	Asset {
		name: "graphql.worker-BSQqfXkz.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphql.worker-BSQqfXkz.js.gz"),
	},
	Asset {
		name: "graphqlMode-CcUqXmxq.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphqlMode-CcUqXmxq.js.gz"),
	},
	Asset {
		name: "index-CXDCXFJ_.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/index-CXDCXFJ_.js.gz"),
	},
	Asset {
		name: "index-DEGWWABC.css",
		content_type: "text/css; charset=utf-8",
		gzip: include_bytes!("../assets/index-DEGWWABC.css.gz"),
	},
	Asset {
		name: "json.worker-CkwOTR90.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/json.worker-CkwOTR90.js.gz"),
	},
	Asset {
		name: "jsonMode-BMftN2Hn.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/jsonMode-BMftN2Hn.js.gz"),
	},
	Asset {
		name: "lite-CYhnKCOO.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/lite-CYhnKCOO.js.gz"),
	},
	Asset {
		name: "monaco-editor-D3y5XVt9.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/monaco-editor-D3y5XVt9.js.gz"),
	},
	Asset {
		name: "mouseTarget-BMQyEYrx.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/mouseTarget-BMQyEYrx.js.gz"),
	},
	Asset {
		name: "register-BYXSDgw0.css",
		content_type: "text/css; charset=utf-8",
		gzip: include_bytes!("../assets/register-BYXSDgw0.css.gz"),
	},
	Asset {
		name: "register-BzDuDl1f.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/register-BzDuDl1f.js.gz"),
	},
	Asset {
		name: "standalone-BpxxLjOF.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/standalone-BpxxLjOF.js.gz"),
	},
	Asset {
		name: "wordPartOperations-BZDdSgZx.css",
		content_type: "text/css; charset=utf-8",
		gzip: include_bytes!("../assets/wordPartOperations-BZDdSgZx.css.gz"),
	},
	Asset {
		name: "wordPartOperations-DZlNXnA8.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/wordPartOperations-DZlNXnA8.js.gz"),
	},
];

#[derive(Debug, Clone, Copy)]
pub struct Asset {
	pub name: &'static str,
	pub content_type: &'static str,
	pub gzip: &'static [u8],
}

pub fn page() -> Asset {
	Asset {
		name: "index.html",
		content_type: "text/html; charset=utf-8",
		gzip: include_bytes!("../assets/index.html.gz"),
	}
}

pub fn assets() -> &'static [Asset] {
	ASSETS
}
