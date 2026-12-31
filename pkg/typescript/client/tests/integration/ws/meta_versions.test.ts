// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Client, WsClient} from "../../../src";
import type {ResponseMeta} from "../../../src/types";

function expectVersions(meta: ResponseMeta | undefined): ResponseMeta {
    // Both bounds must be bigint, otherwise a caller comparing them to a commit version compares text or rounded doubles.
    expect(meta).toBeDefined();
    expect(typeof meta!.written_version).toBe('bigint');
    expect(typeof meta!.durable_version).toBe('bigint');
    expect(meta!.durable_version >= 0n).toBe(true);
    expect(meta!.durable_version <= meta!.written_version).toBe(true);
    return meta!;
}

function expectCommit(meta: ResponseMeta | undefined): bigint {
    // A write must carry a positive commit version, otherwise a caller cannot wait for it to become durable.
    const checked = expectVersions(meta);
    expect(typeof checked.commit_version).toBe('bigint');
    expect(checked.commit_version! > 0n).toBe(true);
    return checked.commit_version!;
}

function expectNeverBack(earlier: ResponseMeta, later: ResponseMeta): void {
    // A later response must never report a lower bound, otherwise a caller sees durability run back.
    expect(later.written_version >= earlier.written_version).toBe(true);
    expect(later.durable_version >= earlier.durable_version).toBe(true);
}

function setup(namespace: string): string {
    // The namespace must be rebuilt on every run, otherwise a retried test fails on the leftover table.
    return `DROP NAMESPACE IF EXISTS ${namespace} CASCADE; CREATE NAMESPACE ${namespace}; CREATE TABLE ${namespace}::t { id: int32 }`;
}

describe.each([
    {format: "results"},
    {format: "rbcf"},
] as const)('Meta versions [$format]', ({format}) => {
    const namespace = `meta_versions_ws_${format}`;
    let wsClient: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    beforeEach(async () => {
        wsClient = await Client.connectWs(process.env.REIFYDB_WS_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN,
            format,
        });
    }, 15000);

    afterEach(async () => {
        wsClient?.disconnect();
    });

    it('a write reports its commit version with the written and durable versions', async () => {
        // A write must report its own commit version, otherwise a caller cannot wait for it to become durable.
        await wsClient.admin(setup(namespace), {}, []);
        const {meta} = await wsClient.commandWithMeta(`INSERT ${namespace}::t [{ id: 1 }]`, {}, []);
        expectCommit(meta);
    });

    it('a query reports no commit version and still reports the written and durable versions', async () => {
        // A query commits nothing, so it must never report a commit version a caller would wait on.
        await wsClient.admin(setup(namespace), {}, []);
        await wsClient.command(`INSERT ${namespace}::t [{ id: 1 }]`, {}, []);
        const {meta} = await wsClient.queryWithMeta(`FROM ${namespace}::t`, {}, []);
        const checked = expectVersions(meta);
        expect('commit_version' in checked).toBe(false);
    });

    it('two writes in a row report growing commit versions and bounds that never go back', async () => {
        // The second commit must be above the first, otherwise a caller cannot order its own writes.
        const created = await wsClient.adminWithMeta(setup(namespace), {}, []);
        const first = await wsClient.commandWithMeta(`INSERT ${namespace}::t [{ id: 1 }]`, {}, []);
        const second = await wsClient.commandWithMeta(`INSERT ${namespace}::t [{ id: 2 }]`, {}, []);
        const read = await wsClient.queryWithMeta(`FROM ${namespace}::t`, {}, []);

        const createdCommit = expectCommit(created.meta);
        const firstCommit = expectCommit(first.meta);
        const secondCommit = expectCommit(second.meta);
        expect(firstCommit > createdCommit).toBe(true);
        expect(secondCommit > firstCommit).toBe(true);
        expect('commit_version' in expectVersions(read.meta)).toBe(false);

        expectNeverBack(created.meta!, first.meta!);
        expectNeverBack(first.meta!, second.meta!);
        expectNeverBack(second.meta!, read.meta!);
    });
});
