// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import type { Params, ResultSet, Column, Diagnostic, ErrorResponse, ShapeNode, DurationValue, WireType, SourcedDiagnostic } from "@reifydb/core";
import { ReifyError } from "@reifydb/core";
import { encodeParams } from "./encoder";

export type { Params, ResultSet, Column, ErrorResponse } from "@reifydb/core";
export { ReifyError } from "@reifydb/core";

export interface AdminRequest {
    id: string;
    type: "Admin";
    payload: {
        rql: string;
        params?: Params;
        format?: "json" | "rbcf";
        unwrap?: boolean;
    }
}

export interface ResponseMeta {
    fingerprint: string;
    duration: string;
    commit_version?: bigint;
    written_version: bigint;
    durable_version: bigint;
}

export interface AdminResponse {
    id: string;
    type: "Admin";
    payload: {
        contentType: string;
        body: any;
        meta?: ResponseMeta;
    };
}

export interface CommandRequest {
    id: string;
    type: "Command";
    payload: {
        rql: string;
        params?: Params;
        format?: "json" | "rbcf";
        unwrap?: boolean;
    }
}

export interface CommandResponse {
    id: string;
    type: "Command";
    payload: {
        contentType: string;
        body: any;
        meta?: ResponseMeta;
    };
}

export interface QueryRequest {
    id: string;
    type: "Query";
    payload: {
        rql: string;
        params?: Params;
        format?: "json" | "rbcf";
        unwrap?: boolean;
    }
}

export interface QueryResponse {
    id: string;
    type: "Query";
    payload: {
        contentType: string;
        body: any;
        meta?: ResponseMeta;
    };
}

export interface CallRequest {
    id: string;
    type: "Call";
    payload: {
        name: string;
        params?: Params;
        format?: "json" | "rbcf";
    }
}

export interface CallResponse {
    id: string;
    type: "Call";
    payload: {
        contentType: string;
        body: any;
        meta?: ResponseMeta;
    };
}

export interface EphemeralSubscriptionSubscribeRequest {
    id: string;
    type: "EphemeralSubscriptionSubscribe";
    payload: {
        ephemeralSubscriptions: {
            rql: string;
            params?: Params;
            options?: EphemeralSubscribeOptions;
        }[];
        format?: "json" | "results" | "rbcf";
    };
}

export interface EphemeralSubscriptionInfo {
    index: number;
    ephemeralSubscriptionId: string;
}

export interface EphemeralSubscriptionSubscribedResponse {
    id: string;
    type: "EphemeralSubscriptionSubscribed";
    payload: {
        ephemeralSubscriptions: EphemeralSubscriptionInfo[];
    };
}

export interface EphemeralSubscriptionUnsubscribeRequest {
    id: string;
    type: "EphemeralSubscriptionUnsubscribe";
    payload: {
        ephemeralSubscriptionIds: string[];
    };
}

export interface EphemeralSubscriptionUnsubscribedResponse {
    id: string;
    type: "EphemeralSubscriptionUnsubscribed";
    payload: {
        ephemeralSubscriptionIds: string[];
    };
}

export interface ChangeEntry {
    ephemeralSubscriptionId: string;
    contentType: string;
    body: any;
}

export interface ChangeMessage {
    type: "EphemeralSubscriptionChange";
    payload: {
        entries: ChangeEntry[];
    };
}

export interface EphemeralSubscriptionClosedMessage {
    type: "EphemeralSubscriptionClosed";
    payload: {
        ephemeralSubscriptionId: string;
        reason?: SourcedDiagnostic;
    };
}

export type EphemeralSubscriptionOperation = 'INSERT' | 'UPDATE' | 'REMOVE' | 'ENTER' | 'LEAVE';

/**
 * Every subscription row carries the server's identity for the underlying row under `#rownum`.
 * `#` is not a legal character in a user column name, so this key can never be shadowed.
 * Use it to key client-side state; `id` is a user column and may not exist or may not be unique.
 */
export type EphemeralSubscriptionRow<T> = T & { "#rownum": number };

export interface EphemeralSubscriptionCallbacks<T = any> {
    onInsert?: (rows: EphemeralSubscriptionRow<T>[]) => void;
    onUpdate?: (rows: EphemeralSubscriptionRow<T>[]) => void;
    onRemove?: (rows: EphemeralSubscriptionRow<T>[]) => void;
    onEnter?: (rows: EphemeralSubscriptionRow<T>[]) => void;
    onLeave?: (rows: EphemeralSubscriptionRow<T>[]) => void;
    // A change that cannot be decoded is reported here; without it the rows would be dropped silently.
    onError?: (error: Error) => void;
    onEphemeralResubscribe?: (ephemeralSubscriptionId: string) => void;
    onClosed?: (reason?: Diagnostic) => void;
}

export interface EphemeralSubscriptionConfig {
    hydrate?: number;
    maxRows?: number;
    throttle?: DurationValue;
    linger?: DurationValue;
}

export interface EphemeralSubscribeOptions {
    hydrate?: number;
    maxRows?: number;
    throttle?: { type: WireType; value: string };
    linger?: { type: WireType; value: string };
}

function durationOption(knob: string, value: DurationValue): { type: WireType; value: string } {
    if (value.isNegative()) {
        throw new Error(`${knob} must not be negative`);
    }
    if (value.toString() === 'none') {
        throw new Error(`${knob} must be a duration`);
    }
    return (encodeParams([value]) as { type: WireType; value: string }[])[0];
}

function rowOption(name: string, value: number): number {
    if (!Number.isSafeInteger(value) || value < 1) {
        throw new Error(`${name} must be a whole number of at least 1, got ${value}`);
    }
    return value;
}

function rowOptions(config?: EphemeralSubscriptionConfig): Pick<EphemeralSubscribeOptions, 'hydrate' | 'maxRows'> {
    const options: Pick<EphemeralSubscribeOptions, 'hydrate' | 'maxRows'> = {};
    if (config?.hydrate !== undefined) {
        options.hydrate = rowOption('hydrate', config.hydrate);
    }
    if (config?.maxRows !== undefined) {
        options.maxRows = rowOption('maxRows', config.maxRows);
    }
    return options;
}

export function encodeEphemeralSubscribeOptions(config?: EphemeralSubscriptionConfig): EphemeralSubscribeOptions {
    const options: EphemeralSubscribeOptions = rowOptions(config);
    if (config?.throttle !== undefined) {
        options.throttle = durationOption('throttle', config.throttle);
    }
    if (config?.linger !== undefined) {
        options.linger = durationOption('linger', config.linger);
    }
    return options;
}

export interface EphemeralSubscribeItem<T = any> {
    rql: string;
    params?: any;
    shape?: ShapeNode;
    callbacks: EphemeralSubscriptionCallbacks<T>;
    config?: EphemeralSubscriptionConfig;
}

export interface AuthRequest {
    id: string;
    type: "Auth";
    payload: {
        token?: string;
        method?: string;
        credentials?: Record<string, string>;
    };
}

export interface AuthResponse {
    id: string;
    type: "Auth";
    payload: {
        status?: "authenticated" | "challenge" | "failed" | "method_not_enabled";
        token?: string;
        identity?: string;
        challengeId?: string;
        payload?: { message: string; nonce: string };
        reason?: string;
    };
}

export type LoginChallengeResult =
    | { kind: "authenticated"; token: string; identity: string }
    | { kind: "challenge"; challengeId: string; message: string; nonce: string };

export interface LogoutRequest {
    id: string;
    type: "Logout";
    payload: {};
}

export interface LogoutResponse {
    id: string;
    type: "Logout";
    payload: {
        status: string;
    };
}

export interface LoginResult {
    token: string;
    identity: string;
}
