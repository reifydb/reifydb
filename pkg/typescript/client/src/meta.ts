// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {ReifyError} from "@reifydb/core";
import type {ResponseMeta} from "./types";

const U64_MAX = 0xffff_ffff_ffff_ffffn;

export interface WireMeta {
    fingerprint: string;
    duration: string;
    commit_version?: string;
    written_version?: string;
    durable_version?: string;
}

export function readMeta(wire: WireMeta): ResponseMeta {
    try {
        return parseMeta(wire);
    } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        throw new ReifyError({
            payload: {
                diagnostic: {sources: [], value: {code: "DECODE", message, notes: []}},
            },
        });
    }
}

export function parseMeta(wire: WireMeta): ResponseMeta {
    const meta: ResponseMeta = {
        fingerprint: wire.fingerprint,
        duration: wire.duration,
        written_version: parseVersion("written_version", wire.written_version),
        durable_version: parseVersion("durable_version", wire.durable_version),
    };
    if (wire.commit_version !== undefined) {
        meta.commit_version = parseVersion("commit_version", wire.commit_version);
    }
    return meta;
}

function parseVersion(name: string, text: string | undefined): bigint {
    if (text === undefined) {
        throw new Error(`the reply could not be read: ${name} is missing`);
    }
    if (typeof text !== "string" || !/^[0-9]+$/.test(text) || BigInt(text) > U64_MAX) {
        throw new Error(`the reply could not be read: ${name} is not a version, got ${JSON.stringify(text)}`);
    }
    return BigInt(text);
}
