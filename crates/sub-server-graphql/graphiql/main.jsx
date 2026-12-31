// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createElement } from 'react';
import { createRoot } from 'react-dom/client';
import { GraphiQL } from 'graphiql';
import { getOperationAST } from 'graphql';
import { createClient } from 'graphql-ws';
import 'graphiql/setup-workers/vite';
import 'graphiql/style.css';
const ask = async (body, headers) => (await fetch(location.pathname, { method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/graphql-response+json', ...headers }, body: JSON.stringify(body) })).json();
const tokenOf = (headers) => Object.entries(headers ?? {}).find(([name]) => name.toLowerCase() === 'authorization')?.[1].replace(/^bearer +/i, '');
const readable = (error) => { throw error instanceof CloseEvent ? new Error(`the server closed the connection: ${error.code} ${error.reason}`) : error; };
const follow = (body, headers) => {
	const changes = createClient({ url: `${location.origin.replace(/^http/, 'ws')}${location.pathname}`, connectionParams: { token: tokenOf(headers) }, retryAttempts: 0 }).iterate(body);
	return { [Symbol.asyncIterator]: () => ({ next: () => changes.next().catch(readable), return: () => changes.return() }) };
};
const isSubscription = (body, options) => Boolean(options?.documentAST) && getOperationAST(options.documentAST, body.operationName)?.operation === 'subscription';
const fetcher = (body, options) => (isSubscription(body, options) ? follow : ask)(body, options?.headers);
createRoot(document.getElementById('root')).render(createElement(GraphiQL, { fetcher }));
