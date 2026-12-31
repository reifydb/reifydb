// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {
    columnsToRows,
    resultsFromWire,
    transformResults,
    checkResults,
    readDiagnostic
} from "@reifydb/core";
import type {
    ShapeNode,
    TypedResults,
} from "@reifydb/core";

import type {
    AdminRequest,
    AdminResponse,
    AuthRequest,
    AuthResponse,
    CommandRequest,
    CommandResponse,
    QueryRequest,
    QueryResponse,
    CallRequest,
    CallResponse,
    ErrorResponse,
    LoginChallengeResult,
    LoginResult,
    LogoutRequest,
    LogoutResponse,
    ResponseMeta,
    EphemeralSubscriptionSubscribeRequest,
    EphemeralSubscriptionSubscribedResponse,
    EphemeralSubscriptionConfig,
    EphemeralSubscriptionUnsubscribeRequest,
    EphemeralSubscriptionUnsubscribedResponse,
    ChangeMessage,
    EphemeralSubscribeItem,
    EphemeralSubscriptionClosedMessage,
    EphemeralSubscriptionInfo
} from "./types";
import {
    encodeEphemeralSubscribeOptions,
    ReifyError
} from "./types";
import {jsonResponseToRows} from "./json-decode";
import {encodeParams} from "./encoder";
import {rbcf} from "./rbcf";
import {CONTENT_TYPE_RBCF} from "./content-types";
import {toCamelCaseKeys, toSnakeCaseKeys, WIRE_PASSTHROUGH_KEYS} from "./case";
import {readMeta, type WireMeta} from "./meta";
import {BinaryKind, decodeChangeListEnvelope, decodeEnvelope, dispatchChange, envelopeIdOf, reportEphemeralSubscriptionError} from "./ephemeral-subscription-decode";

export interface WsClientOptions {
    url: string;
    timeoutMs?: number;
    token?: string;
    maxReconnectAttempts?: number;
    reconnectDelayMs?: number;
    signal?: AbortSignal;
    /**
     * Wire format for data result sets. Defaults to `"results"`.
     *
     * - `"json"`   - rows-shape JSON: `[[{col: val, ...}, ...], ...]`
     * - `"results"` - results-shape JSON: columnar result sets (default)
     * - `"rbcf"`   - results-shape binary (RBCF)
     */
    format?: "json" | "results" | "rbcf";
    /** Invoked when the connection drops, before any reconnection attempt. */
    onDisconnect?: () => void;
    /** Invoked after a successful reconnection, once all subscriptions are re-established. */
    onReconnect?: () => void;
    /** Invoked when a reconnection is refused because the server no longer accepts `token`; the client is closed. */
    onAuthFailed?: (error: ReifyError) => void;
}

interface EphemeralSubscriptionState<T = any> extends EphemeralSubscribeItem<T> {
    ephemeralSubscriptionId: string;
    group: EphemeralSubscriptionState[];
}

interface Caller<T> {
    resolve: (value: T) => void;
    reject: (error: unknown) => void;
}

interface EphemeralSubscribeIntent {
    subscriptions: EphemeralSubscribeItem[];
    caller?: Caller<string[]>;
}

const CONNECTION_LOST: ErrorResponse = {
    id: "connection-error",
    type: "Err",
    payload: {
        diagnostic: {
            sources: [],
            value: {
                code: "CONNECTION_LOST",
                message: "Connection lost",
                notes: []
            },
        }
    }
};

type ResponsePayload = ErrorResponse | AdminResponse | AuthResponse | CommandResponse | QueryResponse | CallResponse | EphemeralSubscriptionSubscribedResponse | EphemeralSubscriptionUnsubscribedResponse | LogoutResponse;

async function createWebSocket(url: string): Promise<WebSocket> {
    let socket: WebSocket;
    if (typeof window !== "undefined" && typeof window.WebSocket !== "undefined") {
        socket = new WebSocket(url);
    } else {
        //@ts-ignore
        const wsModule = await import("ws");
        socket = new wsModule.WebSocket(url);
    }
    try {
        (socket as any).binaryType = "arraybuffer";
    } catch {
    }
    return socket;
}

interface PendingEntry {
    type: string;
    handler: (response: ResponsePayload) => void;
    onConnectionLost?: () => void;
}


export class WsClient {
    private options: WsClientOptions;
    private nextId: number;
    private socket: WebSocket;
    private pending = new Map<string, PendingEntry>();
    private reconnectAttempts: number = 0;
    private shouldReconnect: boolean = true;
    private isReconnecting: boolean = false;
    private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    private reconnectCancel: (() => void) | null = null;
    private subscriptions = new Map<string, EphemeralSubscriptionState>();
    private resubscribing = new Map<string, EphemeralSubscriptionState>();
    private waiting: EphemeralSubscribeIntent[] = [];

    private constructor(socket: WebSocket, options: WsClientOptions) {
        this.options = options;
        this.nextId = 1;
        this.socket = socket;

        this.setupSocketHandlers();
    }

    static async connect(options: WsClientOptions): Promise<WsClient> {
        if (options.signal?.aborted) {
            throw new Error("AbortError");
        }

        const socket = await createWebSocket(options.url);

        if (socket.readyState !== 1) {
            const connectionTimeoutMs = 30000;
            await new Promise<void>((resolve, reject) => {
                const connectionTimeout = setTimeout(() => {
                    cleanup();
                    socket.close();
                    reject(new Error(`WebSocket connection timeout after ${connectionTimeoutMs}ms`));
                }, connectionTimeoutMs);

                const onAbort = () => {
                    cleanup();
                    socket.close();
                    reject(new Error("AbortError"));
                };

                const onOpen = () => {
                    cleanup();
                    resolve();
                };

                const onError = () => {
                    cleanup();
                    reject(new Error("WebSocket connection failed"));
                };

                const cleanup = () => {
                    clearTimeout(connectionTimeout);
                    socket.removeEventListener("open", onOpen);
                    socket.removeEventListener("error", onError);
                    if (options.signal) {
                        options.signal.removeEventListener("abort", onAbort);
                    }
                };

                if (options.signal) {
                    options.signal.addEventListener("abort", onAbort);
                }

                socket.addEventListener("open", onOpen);
                socket.addEventListener("error", onError);
            });
        }

        if (options.signal?.aborted) {
            socket.close();
            throw new Error("AbortError");
        }

        const client = new WsClient(socket, options);
        if (options.token) {
            try {
                await client.resumeSession(options.token);
            } catch (error) {
                await client.disconnect();
                throw error;
            }
        }
        return client;
    }

    /**
     * @param rql - RQL string to execute
     */
    async admin<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<TypedResults<S>> {
        const { results } = await this.adminWithMeta(rql, params, shapes);
        return results;
    }

    async adminWithMeta<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<{ results: TypedResults<S>, meta?: ResponseMeta }> {
        return this.execute("Admin", rql, params, shapes);
    }

    /**
     * @param rql - RQL string to execute
     */
    async command<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<TypedResults<S>> {
        const { results } = await this.commandWithMeta(rql, params, shapes);
        return results;
    }

    async commandWithMeta<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<{ results: TypedResults<S>, meta?: ResponseMeta }> {
        return this.execute("Command", rql, params, shapes);
    }


    /**
     * @param rql - RQL string to execute
     */
    async query<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<TypedResults<S>> {
        const { results } = await this.queryWithMeta(rql, params, shapes);
        return results;
    }

    async queryWithMeta<const S extends readonly ShapeNode[]>(
        rql: string,
        params: any,
        shapes: S
    ): Promise<{ results: TypedResults<S>, meta?: ResponseMeta }> {
        return this.execute("Query", rql, params, shapes);
    }

    /**
     * @param name - globally-unique name of the WS binding to invoke
     */
    async call<const S extends readonly ShapeNode[]>(
        name: string,
        params: any,
        shapes: S
    ): Promise<TypedResults<S>> {
        const { results } = await this.callWithMeta(name, params, shapes);
        return results;
    }

    async callWithMeta<const S extends readonly ShapeNode[]>(
        name: string,
        params: any,
        shapes: S
    ): Promise<{ results: TypedResults<S>, meta?: ResponseMeta }> {
        const id = `req-${this.nextId++}`;

        const encodedParams = params !== undefined && params !== null
            ? encodeParams(params)
            : undefined;

        const { result, meta } = await this.sendWithMeta({
            id,
            type: "Call",
            payload: {
                name,
                params: encodedParams
            },
        } as CallRequest, shapes);

        return { results: transformResults(result, shapes), meta };
    }

    private async execute<const S extends readonly ShapeNode[]>(
        type: "Admin" | "Command" | "Query",
        rql: string,
        params: any,
        shapes: S
    ): Promise<{ results: TypedResults<S>, meta?: ResponseMeta }> {
        const id = `req-${this.nextId++}`;

        const encodedParams = params !== undefined && params !== null
            ? encodeParams(params)
            : undefined;

        const { result, meta } = await this.sendWithMeta({
            id,
            type,
            payload: {
                rql,
                params: encodedParams
            },
        } as AdminRequest | CommandRequest | QueryRequest, shapes);

        return { results: transformResults(result, shapes), meta };
    }

    async ephemeralSubscribe(subscriptions: EphemeralSubscribeItem[]): Promise<string[]> {
        if (subscriptions.length === 0) {
            throw new Error("subscribe requires at least one subscription");
        }
        return new Promise((resolve, reject) => {
            this.dispatch({subscriptions, caller: {resolve, reject}});
        });
    }

    private dispatch(intent: EphemeralSubscribeIntent): void {
        if (this.socket.readyState === 1) {
            this.sendIntent(intent);
        } else if (this.shouldReconnect) {
            this.waiting.push(intent);
        } else {
            this.failIntent(intent, new ReifyError(CONNECTION_LOST));
        }
    }

    private sendIntent(intent: EphemeralSubscribeIntent): Promise<void> {
        return new Promise(done => {
            let request: EphemeralSubscriptionSubscribeRequest;
            try {
                request = this.ephemeralSubscriptionSubscribeRequest(intent);
            } catch (error) {
                this.failIntent(intent, error);
                done();
                return;
            }
            this.pending.set(request.id, {
                type: request.type,
                handler: (response) => {
                    this.settleIntent(intent, response);
                    done();
                },
                onConnectionLost: () => {
                    this.waiting.push(intent);
                    done();
                }
            });
            this.socket.send(JSON.stringify(toSnakeCaseKeys(request, WIRE_PASSTHROUGH_KEYS)));
        });
    }

    private ephemeralSubscriptionSubscribeRequest(intent: EphemeralSubscribeIntent): EphemeralSubscriptionSubscribeRequest {
        const format = this.options.format === "rbcf" ? "rbcf" : "results";
        return {
            id: `sub-${this.nextId++}`,
            type: "EphemeralSubscriptionSubscribe",
            payload: {
                ephemeralSubscriptions: intent.subscriptions.map(m => ({
                    rql: m.rql,
                    params: m.params !== undefined && m.params !== null ? encodeParams(m.params) : undefined,
                    options: encodeEphemeralSubscribeOptions(m.config)
                })) as any,
                format
            }
        };
    }

    private settleIntent(intent: EphemeralSubscribeIntent, response: ResponsePayload): void {
        if (response.type === "Err") {
            this.failIntent(intent, new ReifyError(response));
        } else if (response.type === "EphemeralSubscriptionSubscribed") {
            this.attach(intent, response.payload.ephemeralSubscriptions);
        } else {
            this.failIntent(intent, new Error("Unexpected response type"));
        }
    }

    private attach(intent: EphemeralSubscribeIntent, acked: EphemeralSubscriptionInfo[]): void {
        const group: EphemeralSubscriptionState[] = [];
        const ephemeralSubscriptionIds: string[] = new Array(intent.subscriptions.length);
        for (const info of acked) {
            const subscription = intent.subscriptions[info.index];
            if (!subscription) continue;
            ephemeralSubscriptionIds[info.index] = info.ephemeralSubscriptionId;
            const state: EphemeralSubscriptionState = {
                ephemeralSubscriptionId: info.ephemeralSubscriptionId,
                rql: subscription.rql,
                params: subscription.params,
                shape: subscription.shape,
                callbacks: subscription.callbacks,
                config: subscription.config,
                group
            };
            group.push(state);
            this.subscriptions.set(info.ephemeralSubscriptionId, state);
        }
        if (intent.caller) {
            intent.caller.resolve(ephemeralSubscriptionIds);
            return;
        }
        const released: EphemeralSubscriptionState[] = [];
        intent.subscriptions.forEach((subscription, index) => {
            const id = ephemeralSubscriptionIds[index];
            const state = id === undefined ? undefined : this.subscriptions.get(id);
            if (!this.drop(subscription)) {
                if (state) released.push(state);
            } else if (state) {
                this.notifyEphemeralResubscribed(state);
            } else {
                reportEphemeralSubscriptionError(subscription, new Error("the subscribe ack named no id for this subscription"));
            }
        });
        this.giveBack(released);
    }

    private notifyEphemeralResubscribed(state: EphemeralSubscriptionState): void {
        try {
            state.callbacks.onEphemeralResubscribe?.(state.ephemeralSubscriptionId);
        } catch (error) {
            reportEphemeralSubscriptionError(state, error);
        }
    }

    private failIntent(intent: EphemeralSubscribeIntent, error: unknown): void {
        if (intent.caller) {
            intent.caller.reject(error);
            return;
        }
        intent.subscriptions.filter(subscription => this.drop(subscription)).forEach(subscription => reportEphemeralSubscriptionError(subscription, error));
    }

    private held(subscription: EphemeralSubscribeItem): boolean {
        return this.resubscribing.get((subscription as EphemeralSubscriptionState).ephemeralSubscriptionId) === subscription;
    }

    private drop(subscription: EphemeralSubscribeItem): boolean {
        return this.held(subscription) && this.resubscribing.delete((subscription as EphemeralSubscriptionState).ephemeralSubscriptionId);
    }

    private stillWanted(intent: EphemeralSubscribeIntent): EphemeralSubscribeIntent | undefined {
        if (intent.caller) {
            return intent;
        }
        const subscriptions = intent.subscriptions.filter(subscription => this.held(subscription));
        return subscriptions.length > 0 ? {...intent, subscriptions} : undefined;
    }

    private giveBack(states: EphemeralSubscriptionState[]): void {
        if (states.length === 0) return;
        this.ephemeralUnsubscribe(states.map(state => state.ephemeralSubscriptionId))
            .catch(error => states.forEach(state => reportEphemeralSubscriptionError(state, error)));
    }

    private unregister(ephemeralSubscriptionId: string): void {
        this.subscriptions.delete(ephemeralSubscriptionId);
    }

    async ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void> {
        const held = ephemeralSubscriptionIds.filter(id => this.subscriptions.has(id));
        ephemeralSubscriptionIds.filter(id => !this.subscriptions.has(id)).forEach(id => this.resubscribing.delete(id));
        if (held.length === 0) return;
        if (this.socket.readyState !== 1) {
            held.forEach(id => this.unregister(id));
            return;
        }

        const id = `unsub-${this.nextId++}`;

        const request: EphemeralSubscriptionUnsubscribeRequest = {
            id,
            type: "EphemeralSubscriptionUnsubscribe",
            payload: {ephemeralSubscriptionIds: held}
        };

        return new Promise((resolve, reject) => {
            this.pending.set(id, {
                type: "EphemeralSubscriptionUnsubscribe",
                handler: (response) => {
                    if (response.type === "Err") {
                        reject(new ReifyError(response));
                    } else if (response.type === "EphemeralSubscriptionUnsubscribed") {
                        held.forEach(ephemeralSubscriptionId => this.unregister(ephemeralSubscriptionId));
                        resolve();
                    } else {
                        reject(new Error("Unexpected response type"));
                    }
                },
                onConnectionLost: () => {
                    held.forEach(ephemeralSubscriptionId => this.unregister(ephemeralSubscriptionId));
                    resolve();
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys(request, WIRE_PASSTHROUGH_KEYS)));
        });
    }

    async send(req: AdminRequest | CommandRequest | QueryRequest | CallRequest): Promise<any> {
        const { result } = await this.sendWithMeta(req);
        return result;
    }

    async sendWithMeta(
        req: AdminRequest | CommandRequest | QueryRequest | CallRequest,
        shapes?: readonly ShapeNode[],
    ): Promise<{ result: any, meta?: ResponseMeta }> {
        const id = req.id;

        if (this.socket.readyState !== 1) {
            throw new ReifyError({
                payload: {
                    diagnostic: {
                        sources: [],
                        value: {
                            code: "CONNECTION_LOST",
                            message: "Connection lost",
                            notes: []
                        },
                    }
                }
            });
        }

        req = {
            ...req,
            payload: { ...req.payload, format: this.wireFormat() },
        } as AdminRequest | CommandRequest | QueryRequest | CallRequest;

        const response = await new Promise<ResponsePayload>((resolve, reject) => {
            const timeoutMs = this.options.timeoutMs ?? 30_000;
            const timeout = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error("ReifyDB query timeout"));
            }, timeoutMs);

            this.pending.set(id, {
                type: req.type,
                handler: (res) => {
                    clearTimeout(timeout);
                    resolve(res);
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys(req, WIRE_PASSTHROUGH_KEYS)));
        });

        if (response.type === "Err") {
            throw new ReifyError(response);

        }

        if (response.type !== req.type) {
            throw new Error(`Unexpected response type: ${response.type}`);
        }

        const contentType = (response.payload as any).contentType;
        const carried = (response.payload as any).meta as ResponseMeta | WireMeta | undefined;
        const meta = contentType === CONTENT_TYPE_RBCF
            ? carried as ResponseMeta | undefined
            : carried && readMeta(carried as WireMeta);

        if (this.wireFormat() === "json") {
            return { result: jsonResponseToRows(response.payload.body ?? [], shapes), meta };
        }
        // An rbcf response was decoded from bytes and already carries the client's own types; a results
        // response carries the wire's rendering and has to be read into them first.
        const raw = response.payload.body?.results;
        if (!Array.isArray(raw)) {
            throw new Error(`A results response must carry a list of result sets, got ${JSON.stringify(response.payload.body)}`);
        }
        const results = contentType === CONTENT_TYPE_RBCF ? raw : resultsFromWire(raw);
        if (shapes) checkResults(results, shapes);
        return {
            result: results.map((result: any) => columnsToRows(result.columns)),
            meta,
        };
    }

    private wireFormat(): "json" | "results" | "rbcf" {
        return this.options.format ?? "results";
    }


    async loginWithPassword(identity: string, password: string): Promise<LoginResult> {
        return this.login("password", {identifier: identity, password});
    }

    async loginWithToken(token: string): Promise<LoginResult> {
        return this.login("token", {token});
    }

    private async resumeSession(token: string): Promise<void> {
        const id = `auth-${this.nextId++}`;

        const response = await new Promise<ResponsePayload>((resolve, reject) => {
            const timeoutMs = this.options.timeoutMs ?? 30_000;
            const timeout = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error("Session resume timeout"));
            }, timeoutMs);

            this.pending.set(id, {
                type: "Auth",
                handler: (res) => {
                    clearTimeout(timeout);
                    resolve(res);
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys({id, type: "Auth", payload: {token}}, WIRE_PASSTHROUGH_KEYS)));
        });

        if (response.type === "Err") {
            throw new ReifyError(response);
        }
    }

    async login(method: string, credentials: Record<string, string>): Promise<LoginResult> {
        const id = `auth-${this.nextId++}`;

        const request: AuthRequest = {
            id,
            type: "Auth",
            payload: {method, credentials}
        };

        const response = await new Promise<ResponsePayload>((resolve, reject) => {
            const timeoutMs = this.options.timeoutMs ?? 30_000;
            const timeout = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error("Login timeout"));
            }, timeoutMs);

            this.pending.set(id, {
                type: "Auth",
                handler: (res) => {
                    clearTimeout(timeout);
                    resolve(res);
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys(request, WIRE_PASSTHROUGH_KEYS)));
        });

        if (response.type === "Err") {
            throw new ReifyError(response);
        }

        if (response.type !== "Auth") {
            throw new Error(`Unexpected response type: ${response.type}`);
        }

        const payload = (response as AuthResponse).payload;
        if (payload.status !== "authenticated" || !payload.token || !payload.identity) {
            throw new Error("Authentication failed");
        }

        this.options.token = payload.token;

        return {token: payload.token, identity: payload.identity};
    }

    async loginChallenge(method: string, credentials: Record<string, string>): Promise<LoginChallengeResult> {
        const id = `auth-${this.nextId++}`;

        const request: AuthRequest = {
            id,
            type: "Auth",
            payload: {method, credentials}
        };

        const response = await new Promise<ResponsePayload>((resolve, reject) => {
            const timeoutMs = this.options.timeoutMs ?? 30_000;
            const timeout = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error("Login timeout"));
            }, timeoutMs);

            this.pending.set(id, {
                type: "Auth",
                handler: (res) => {
                    clearTimeout(timeout);
                    resolve(res);
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys(request, WIRE_PASSTHROUGH_KEYS)));
        });

        if (response.type === "Err") {
            throw new ReifyError(response);
        }

        if (response.type !== "Auth") {
            throw new Error(`Unexpected response type: ${response.type}`);
        }

        const payload = (response as AuthResponse).payload;

        if (payload.status === "challenge") {
            if (!payload.challengeId || !payload.payload?.message || !payload.payload?.nonce) {
                throw new Error("Malformed challenge response");
            }
            return {
                kind: "challenge",
                challengeId: payload.challengeId,
                message: payload.payload.message,
                nonce: payload.payload.nonce,
            };
        }

        if (payload.status === "authenticated" && payload.token && payload.identity) {
            this.options.token = payload.token;
            return {kind: "authenticated", token: payload.token, identity: payload.identity};
        }

        throw new Error(`Authentication failed: ${payload.reason ?? "unknown"}`);
    }

    async logout(): Promise<void> {
        if (!this.options.token) {
            return;
        }

        const id = `logout-${this.nextId++}`;

        const response = await new Promise<ResponsePayload>((resolve, reject) => {
            const timeoutMs = this.options.timeoutMs ?? 30_000;
            const timeout = setTimeout(() => {
                this.pending.delete(id);
                reject(new Error("Logout timeout"));
            }, timeoutMs);

            this.pending.set(id, {
                type: "Logout",
                handler: (res) => {
                    clearTimeout(timeout);
                    resolve(res);
                }
            });

            this.socket.send(JSON.stringify(toSnakeCaseKeys({id, type: "Logout"}, WIRE_PASSTHROUGH_KEYS)));
        });

        if (response.type === "Err") {
            throw new ReifyError(response);
        }

        this.options = {...this.options, token: undefined};
    }

    async disconnect(): Promise<void> {
        this.shouldReconnect = false;
        this.subscriptions.clear();
        this.resubscribing.clear();
        this.failWaiting();

        if (this.reconnectTimer !== null) {
            clearTimeout(this.reconnectTimer);
            this.reconnectTimer = null;
        }
        if (this.reconnectCancel !== null) {
            const cancel = this.reconnectCancel;
            this.reconnectCancel = null;
            cancel();
        }

        const socket = this.socket;
        if (socket.readyState === 3) {
            return;
        }

        await new Promise<void>(resolve => {
            const closeTimeoutMs = 250;
            let settled = false;
            const finish = () => {
                if (settled) return;
                settled = true;
                clearTimeout(timeout);
                socket.removeEventListener("close", onClose);
                resolve();
            };
            const onClose = () => finish();
            const timeout = setTimeout(finish, closeTimeoutMs);
            socket.addEventListener("close", onClose);
            try {
                socket.close();
            } catch {
                finish();
            }
        });
    }

    private handleDisconnect() {
        this.options.onDisconnect?.();
        this.rejectAllPendingRequests();

        if (this.isReconnecting) {
            return;
        }

        const maxAttempts = this.options.maxReconnectAttempts ?? 5;
        if (this.shouldReconnect && this.reconnectAttempts >= maxAttempts) {
            console.error(`Max reconnection attempts (${maxAttempts}) reached`);
            this.shouldReconnect = false;
        }

        if (!this.shouldReconnect) {
            this.failWaiting();
            return;
        }

        this.attemptReconnect();
    }

    private failWaiting(): void {
        const waiting = this.waiting;
        this.waiting = [];
        for (const intent of waiting) {
            intent.caller?.reject(new ReifyError(CONNECTION_LOST));
        }
    }

    private async attemptReconnect() {
        this.isReconnecting = true;
        this.reconnectAttempts++;

        const baseDelay = this.options.reconnectDelayMs ?? 1000;
        const delay = baseDelay * Math.pow(2, this.reconnectAttempts - 1);

        console.log(`Attempting reconnection in ${delay}ms`);

        const cancelled = await new Promise<boolean>(resolve => {
            this.reconnectCancel = () => {
                if (this.reconnectTimer !== null) {
                    clearTimeout(this.reconnectTimer);
                    this.reconnectTimer = null;
                }
                this.reconnectCancel = null;
                resolve(true);
            };
            this.reconnectTimer = setTimeout(() => {
                this.reconnectTimer = null;
                this.reconnectCancel = null;
                resolve(false);
            }, delay);
        });

        if (cancelled || !this.shouldReconnect) {
            this.isReconnecting = false;
            return;
        }

        try {
            const socket = await createWebSocket(this.options.url);

            if (socket.readyState !== 1) {
                const connectionTimeoutMs = 30000;
                await new Promise<void>((resolve, reject) => {
                    const connectionTimeout = setTimeout(() => {
                        socket.removeEventListener("open", onOpen);
                        socket.removeEventListener("error", onError);
                        socket.close();
                        reject(new Error(`WebSocket reconnection timeout after ${connectionTimeoutMs}ms`));
                    }, connectionTimeoutMs);

                    const onOpen = () => {
                        clearTimeout(connectionTimeout);
                        socket.removeEventListener("open", onOpen);
                        socket.removeEventListener("error", onError);
                        resolve();
                    };

                    const onError = () => {
                        clearTimeout(connectionTimeout);
                        socket.removeEventListener("open", onOpen);
                        socket.removeEventListener("error", onError);
                        reject(new Error("WebSocket connection failed"));
                    };

                    socket.addEventListener("open", onOpen);
                    socket.addEventListener("error", onError);
                });
            }

            if (!this.shouldReconnect) {
                socket.close();
                this.isReconnecting = false;
                return;
            }

            this.socket = socket;
            this.setupSocketHandlers();
            this.reconnectAttempts = 0;
            this.isReconnecting = false;

            if (this.options.token) {
                try {
                    await this.resumeSession(this.options.token);
                } catch (error) {
                    if (error instanceof ReifyError) {
                        await this.disconnect();
                        this.options.onAuthFailed?.(error);
                        return;
                    }
                    socket.close();
                    return;
                }
            }

            if (await this.ephemeralResubscribeAll()) {
                this.options.onReconnect?.();
            }
        } catch (error) {
            this.isReconnecting = false;
            this.handleDisconnect();
        }
    }

    private async ephemeralResubscribeAll(): Promise<boolean> {
        const socket = this.socket;
        const groups = new Set<EphemeralSubscriptionState[]>();
        this.subscriptions.forEach(state => groups.add(state.group));
        const intents: EphemeralSubscribeIntent[] = [
            ...Array.from(groups, (group): EphemeralSubscribeIntent => ({
                subscriptions: group.filter(state => this.subscriptions.get(state.ephemeralSubscriptionId) === state)
            })),
            ...this.waiting
        ];

        this.subscriptions.forEach(state => this.resubscribing.set(state.ephemeralSubscriptionId, state));
        this.subscriptions.clear();
        this.waiting = [];

        for (let i = 0; i < intents.length; i++) {
            if (this.socket !== socket || socket.readyState !== 1) {
                this.waiting.push(...intents.slice(i));
                return false;
            }
            const intent = this.stillWanted(intents[i]);
            if (intent !== undefined) {
                await this.sendIntent(intent);
            }
        }
        return this.socket === socket && socket.readyState === 1;
    }

    private handleChangeMessage(msg: ChangeMessage): void {
        for (const entry of msg.payload.entries) {
            this.deliverChange(entry.ephemeralSubscriptionId, entry.contentType, entry.body);
        }
    }

    private deliverChange(ephemeralSubscriptionId: string, contentType: string, body: any): void {
        const state = this.subscriptions.get(ephemeralSubscriptionId);
        if (!state) {
            console.error('No state for ephemeralSubscriptionId:', ephemeralSubscriptionId);
            return;
        }
        dispatchChange(state, contentType, body);
    }

    private handleEphemeralSubscriptionClosed(msg: EphemeralSubscriptionClosedMessage): void {
        const state = this.subscriptions.get(msg.payload.ephemeralSubscriptionId);
        if (!state) return;
        this.unregister(state.ephemeralSubscriptionId);
        try {
            state.callbacks.onClosed?.(msg.payload.reason && readDiagnostic(msg.payload.reason));
        } catch (error) {
            reportEphemeralSubscriptionError(state, error);
        }
    }

    private setupSocketHandlers() {
        this.socket.onmessage = (event) => {
            const data = event.data;

            if (data instanceof ArrayBuffer) {
                this.handleBinaryMessage(new Uint8Array(data));
                return;
            }
            if (typeof data !== "string") {
                const buf = data as { buffer?: ArrayBuffer; byteOffset?: number; byteLength?: number };
                if (buf && typeof buf.byteLength === "number" && buf.buffer instanceof ArrayBuffer) {
                    const u8 = new Uint8Array(buf.buffer, buf.byteOffset ?? 0, buf.byteLength);
                    this.handleBinaryMessage(u8);
                    return;
                }
                return;
            }

            const msg = toCamelCaseKeys<any>(JSON.parse(data), WIRE_PASSTHROUGH_KEYS);

            if (!msg.id) {
                switch (msg.type) {
                    case "EphemeralSubscriptionChange":
                        this.handleChangeMessage(msg);
                        return;
                    case "EphemeralSubscriptionClosed":
                        this.handleEphemeralSubscriptionClosed(msg);
                        return;
                }
                return;
            }

            const {id, type, payload} = msg;

            const entry = this.pending.get(id);
            if (!entry) {
                return;
            }

            this.pending.delete(id);
            entry.handler({id, type, payload});
        };

        this.socket.onerror = (err) => {
            console.error("WebSocket error", err);
        };

        this.socket.onclose = () => {
            this.handleDisconnect();
        };
    }

    private rejectAllPendingRequests() {
        for (const entry of this.pending.values()) {
            if (entry.onConnectionLost) {
                entry.onConnectionLost();
            } else {
                entry.handler(CONNECTION_LOST);
            }
        }
        this.pending.clear();
    }

    private failBinaryEnvelope(bytes: Uint8Array, error: unknown) {
        const message = error instanceof Error ? error.message : String(error);
        const id = envelopeIdOf(bytes);
        const entry = id === undefined ? undefined : this.pending.get(id);
        if (entry === undefined) {
            console.error(`Failed to decode a binary envelope: ${message}`);
            return;
        }
        this.pending.delete(id!);
        entry.handler({
            id: id!,
            type: "Err",
            payload: {
                diagnostic: { sources: [], value: { code: "RBCF_DECODE", message, notes: [] } }
            }
        } as ErrorResponse);
    }

    private handleBinaryMessage(bytes: Uint8Array) {
        if (bytes.length > 0 && bytes[0] === BinaryKind.Change) {
            this.handleBinaryChangeList(bytes);
            return;
        }

        let envelope;
        try {
            envelope = decodeEnvelope(bytes);
        } catch (e) {
            this.failBinaryEnvelope(bytes, e);
            return;
        }
        const {id, rbcf: rbcfBytes} = envelope;

        const entry = this.pending.get(id);
        if (!entry) return;
        this.pending.delete(id);

        let results: any[];
        try {
            results = rbcf.decode(rbcfBytes);
        } catch (e) {
            const msg = e instanceof Error ? e.message : String(e);
            entry.handler({
                id,
                type: "Err",
                payload: {
                    diagnostic: { sources: [], value: { code: "RBCF_DECODE", message: msg, notes: [] } }
                }
            } as ErrorResponse);
            return;
        }

        entry.handler({
            id,
            type: entry.type,
            payload: {
                contentType: CONTENT_TYPE_RBCF,
                body: { results },
                meta: envelope.meta,
            },
        } as ResponsePayload);
    }

    private handleBinaryChangeList(bytes: Uint8Array) {
        let envelope;
        try {
            envelope = decodeChangeListEnvelope(bytes);
        } catch (e) {
            console.error(`Failed to decode a binary change envelope: ${e instanceof Error ? e.message : String(e)}`);
            return;
        }
        for (const entry of envelope.entries) {
            const state = this.subscriptions.get(entry.ephemeralSubscriptionId);
            if (!state) {
                console.error('No state for ephemeralSubscriptionId:', entry.ephemeralSubscriptionId);
                continue;
            }
            let results: any[];
            try {
                results = rbcf.decode(entry.rbcf);
            } catch (e) {
                reportEphemeralSubscriptionError(state, e);
                continue;
            }
            dispatchChange(state, CONTENT_TYPE_RBCF, {results});
        }
    }
}
