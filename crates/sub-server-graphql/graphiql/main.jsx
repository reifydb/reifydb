// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createElement } from 'react';
import { createRoot } from 'react-dom/client';
import { GraphiQL } from 'graphiql';
import 'graphiql/setup-workers/vite';
import 'graphiql/style.css';
const fetcher = async (body, options) => (await fetch('/graphql', { method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/graphql-response+json', ...options?.headers }, body: JSON.stringify(body) })).json();
createRoot(document.getElementById('root')).render(createElement(GraphiQL, { fetcher }));
