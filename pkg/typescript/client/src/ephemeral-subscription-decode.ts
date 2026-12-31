// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// Decoding and dispatch for subscription change traffic, kept clear of any one transport.
// The server emits the same encoded envelopes over the WebSocket and over the native bridge,
// so the turn from wire bytes to callback rows lives here once rather than once per socket.

import {
    columnsToRows,
    resultsFromWire,
    transformResult,
    checkResult
} from "@reifydb/core";
import type {
    ShapeNode,
} from "@reifydb/core";

import type {
    ResponseMeta,
    EphemeralSubscriptionCallbacks
} from "./types";
import {CONTENT_TYPE_RESULTS} from "./content-types";
import {parseMeta, type WireMeta} from "./meta";

export enum BinaryKind {
    Response = 0x00,
    Change = 0x01,
}

export interface BinaryEnvelope {
    kind: BinaryKind;
    id: string;
    meta?: ResponseMeta;
    rbcf: Uint8Array;
}

// A transport keeps whatever bookkeeping its own registry needs; dispatch only ever reaches for
// the callbacks and the shape, so each transport hands its own subscription record over as-is.
export interface EphemeralSubscriptionTarget {
    callbacks: EphemeralSubscriptionCallbacks<any>;
    shape?: ShapeNode;
}

export function envelopeIdOf(bytes: Uint8Array): string | undefined {
    if (bytes.length < 5) return undefined;
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const idLen = view.getUint32(1, true);
    if (bytes.length < 5 + idLen) return undefined;
    return new TextDecoder("utf-8").decode(bytes.subarray(5, 5 + idLen));
}

export function decodeEnvelope(bytes: Uint8Array): BinaryEnvelope {
    if (bytes.length < 5) {
        throw new Error(`A binary envelope needs at least 5 bytes, got ${bytes.length}`);
    }
    const kind = bytes[0] as BinaryKind;
    if (kind !== BinaryKind.Response) {
        throw new Error(`Unknown binary envelope kind ${bytes[0]}`);
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const idLen = view.getUint32(1, true);
    if (bytes.length < 5 + idLen + 4) {
        throw new Error(`A binary envelope declares a ${idLen} byte id that runs past its ${bytes.length} bytes`);
    }
    const decoder = new TextDecoder("utf-8");
    const id = decoder.decode(bytes.subarray(5, 5 + idLen));

    const metaLen = view.getUint32(5 + idLen, true);
    if (bytes.length < 5 + idLen + 4 + metaLen) {
        throw new Error(`A binary envelope declares ${metaLen} bytes of metadata that run past its ${bytes.length} bytes`);
    }

    let wireMeta: WireMeta | undefined;
    if (metaLen > 0) {
        const metaJson = decoder.decode(bytes.subarray(5 + idLen + 4, 5 + idLen + 4 + metaLen));
        try {
            wireMeta = JSON.parse(metaJson);
        } catch (error) {
            throw new Error(`Binary envelope ${id} carries metadata that is not JSON: ${error}`);
        }
    }

    const rbcfBytes = bytes.subarray(5 + idLen + 4 + metaLen);
    return {kind, id, meta: wireMeta && parseMeta(wireMeta), rbcf: rbcfBytes};
}

export interface ChangeListEnvelope {
    entries: Array<{ ephemeralSubscriptionId: string; rbcf: Uint8Array }>;
}

export function decodeChangeListEnvelope(bytes: Uint8Array): ChangeListEnvelope {
    if (bytes.length < 5) {
        throw new Error(`A change envelope needs at least 5 bytes, got ${bytes.length}`);
    }
    if (bytes[0] !== BinaryKind.Change) {
        throw new Error(`A change envelope starts with kind ${BinaryKind.Change}, got ${bytes[0]}`);
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const decoder = new TextDecoder("utf-8");

    const numEntries = view.getUint32(1, true);
    let offset = 5;

    const entries: Array<{ ephemeralSubscriptionId: string; rbcf: Uint8Array }> = [];
    for (let i = 0; i < numEntries; i++) {
        if (bytes.length < offset + 4) {
            throw new Error(`Change envelope ends before entry ${i} declares its subscription id`);
        }
        const subIdLen = view.getUint32(offset, true);
        offset += 4;
        if (bytes.length < offset + subIdLen + 4) {
            throw new Error(`Change envelope entry ${i} declares a ${subIdLen} byte id that runs past its ${bytes.length} bytes`);
        }
        const ephemeralSubscriptionId = decoder.decode(bytes.subarray(offset, offset + subIdLen));
        offset += subIdLen;

        const rbcfLen = view.getUint32(offset, true);
        offset += 4;
        if (bytes.length < offset + rbcfLen) {
            throw new Error(`Change envelope entry ${i} declares ${rbcfLen} payload bytes that run past its ${bytes.length} bytes`);
        }
        const rbcfBytes = bytes.subarray(offset, offset + rbcfLen);
        offset += rbcfLen;

        entries.push({ephemeralSubscriptionId, rbcf: rbcfBytes});
    }

    if (offset !== bytes.length) {
        throw new Error(`Change envelope carries ${bytes.length - offset} bytes past its ${numEntries} entries`);
    }

    return {entries};
}

export function dispatchChange(target: EphemeralSubscriptionTarget, contentType: string, body: any): void {
    // The results content type carries each column's type in the wire's rendering; rbcf changes were
    // already decoded into the client's own types on the way in.
    const raw = body?.results;
    if (!Array.isArray(raw)) {
        reportEphemeralSubscriptionError(target, new Error(`A change body must carry a list of result sets, got ${JSON.stringify(body)}`));
        return;
    }
    const fromWire = contentType === CONTENT_TYPE_RESULTS;
    for (const rawResult of raw) {
        // One undecodable result set must not abandon the result sets after it, nor escape into the
        // socket handler, where it would stall every later message on this connection. The
        // wire types are read per result set for that reason: a malformed descriptor is the one
        // result set's problem, not the whole message's.
        try {
            dispatchChangeResult(target, fromWire ? resultsFromWire([rawResult])[0] : rawResult);
        } catch (error) {
            reportEphemeralSubscriptionError(target, error);
        }
    }
}

export function reportEphemeralSubscriptionError(target: EphemeralSubscriptionTarget, error: unknown): void {
    const reported = error instanceof Error ? error : new Error(String(error));
    if (target.callbacks.onError) {
        target.callbacks.onError(reported);
        return;
    }
    console.error('Subscription change could not be delivered:', reported);
}

export function dispatchChangeResult(target: EphemeralSubscriptionTarget, result: any): void {
    if (result?.op !== undefined && ![1, 2, 3, 4, 5].includes(result.op)) {
        throw new Error(`Unknown change op ${result.op}`);
    }

    const rows = resultToRows(result, target.shape);
    if (rows.length === 0) return;

    switch (result.op) {
        case 2:
            target.callbacks.onUpdate?.(rows);
            break;
        case 3:
            target.callbacks.onRemove?.(rows);
            break;
        case 4:
            target.callbacks.onEnter?.(rows);
            break;
        case 5:
            target.callbacks.onLeave?.(rows);
            break;
        default:
            target.callbacks.onInsert?.(rows);
            break;
    }
}

export function resultToRows(result: any, shape?: ShapeNode): any[] {
    if (!Array.isArray(result?.columns)) {
        throw new Error(`A change result set must carry a list of columns, got ${JSON.stringify(result)}`);
    }
    if (result.columns.length === 0) return [];
    if (shape) checkResult(result.columns, shape);

    const rows = columnsToRows(result.columns);
    return shape ? rows.map(row => transformResult(row, shape)) : rows;
}
