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
		name: "graphqlMode-Bd9ObEOM.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/graphqlMode-Bd9ObEOM.js.gz"),
	},
	Asset {
		name: "index-BklmvDIy.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/index-BklmvDIy.js.gz"),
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
		name: "jsonMode-os6q7IUM.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/jsonMode-os6q7IUM.js.gz"),
	},
	Asset {
		name: "lite-BdQnKZNr.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/lite-BdQnKZNr.js.gz"),
	},
	Asset {
		name: "monaco-editor-CSrAqhXX.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/monaco-editor-CSrAqhXX.js.gz"),
	},
	Asset {
		name: "mouseTarget-eVpeucdd.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/mouseTarget-eVpeucdd.js.gz"),
	},
	Asset {
		name: "register-BYXSDgw0.css",
		content_type: "text/css; charset=utf-8",
		gzip: include_bytes!("../assets/register-BYXSDgw0.css.gz"),
	},
	Asset {
		name: "register-Cv8ItQGG.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/register-Cv8ItQGG.js.gz"),
	},
	Asset {
		name: "standalone-BpxxLjOF.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/standalone-BpxxLjOF.js.gz"),
	},
	Asset {
		name: "wordPartOperations-DITq6I2y.css",
		content_type: "text/css; charset=utf-8",
		gzip: include_bytes!("../assets/wordPartOperations-DITq6I2y.css.gz"),
	},
	Asset {
		name: "wordPartOperations-DshvqQ6T.js",
		content_type: "text/javascript; charset=utf-8",
		gzip: include_bytes!("../assets/wordPartOperations-DshvqQ6T.js.gz"),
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
