// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, TypeValuePair, WireCellValue} from './value';
import {ShapeNode, InferShape} from './shape';
import {SourcedDiagnostic, SourcedDiagnosticValue, readDiagnostic} from './diagnostic';

export type Params = (TypeValuePair | null)[] | Record<string, TypeValuePair | null>;

export interface ResultSet {
    columns: Column[];
}

export interface DiagnosticColumn {
    name: string,
    type: Type,
}

export interface Fragment {
    text: string
    line?: number,
    column?: number,
    source?: string,
}

export interface Diagnostic {
    code: string,
    rql?: string;
    message: string,
    column?: DiagnosticColumn,
    fragment?: Fragment,
    label?: string,
    help?: string,
    notes: Array<string>,
    cause?: Diagnostic,
}

export interface Column {
    name: string;
    type: Type;
    payload: WireCellValue[];
}

export interface ErrorResponse {
    id: string;
    type: "Err";
    payload: {
        diagnostic: SourcedDiagnostic;
        index?: number;
    };
}

export class ReifyError extends Error {
    public readonly code: string;
    public readonly rql?: string;
    public readonly column?: DiagnosticColumn;
    public readonly fragment?: Fragment;
    public readonly label?: string;
    public readonly help?: string;
    public readonly notes: string[];
    public readonly cause?: Diagnostic;
    public readonly index?: number;

    constructor(response: Pick<ErrorResponse, "payload">) {
        const diagnostic = readDiagnostic(response.payload.diagnostic);
        const message = `[${diagnostic.code}] ${diagnostic.message}` +
            (diagnostic.label ? ` — ${diagnostic.label}` : "");

        super(message);

        this.name = "ReifyError";
        this.code = diagnostic.code;
        this.rql = diagnostic.rql;
        this.column = diagnostic.column;
        this.fragment = diagnostic.fragment;
        this.label = diagnostic.label;
        this.help = diagnostic.help;
        this.notes = diagnostic.notes ?? [];
        this.cause = diagnostic.cause;
        this.index = response.payload.index;

        // Required for instanceof checks to work properly
        Object.setPrototypeOf(this, new.target.prototype);
    }

    static fromDiagnostic(diagnostic: Diagnostic, index?: number): ReifyError {
        const sources: string[] = [];
        return new ReifyError({payload: {diagnostic: {sources, value: toSourced(diagnostic, sources)}, index}});
    }

    toString(): string {
        const location = this.fragment
            ? `line ${this.fragment.line}, offset ${this.fragment.column}`
            : "unknown location";

        const notes = this.notes.length
            ? `\nNotes:\n- ${this.notes.join("\n- ")}`
            : "";

        const help = this.help
            ? `\nHelp: ${this.help}`
            : "";

        return `${this.name}: ${this.message}\nAt ${location}${help}${notes}`;
    }
}

function toSourced(diagnostic: Diagnostic, sources: string[]): SourcedDiagnosticValue {
    const {fragment, cause, ...rest} = diagnostic;
    const value: SourcedDiagnosticValue = {...rest};
    if (fragment && fragment.line !== undefined && fragment.column !== undefined) {
        const end = new TextEncoder().encode(fragment.text).length;
        sources.push(fragment.text);
        value.fragment = {Statement: {sourceId: sources.length - 1, range: {start: 0, end}, line: fragment.line, column: fragment.column}};
    } else if (fragment) {
        value.fragment = {Internal: {text: fragment.text}};
    }
    if (cause) {
        value.cause = toSourced(cause, sources);
    }
    return value;
}

/**
 * Simplified type for inferring result set results to avoid deep instantiation
 * This provides a workaround for TypeScript's limitation with deeply nested types
 */
export type TypedResults<S extends readonly ShapeNode[]> =
    S extends readonly [infer First, ...infer Rest]
        ? First extends ShapeNode
            ? Rest extends readonly ShapeNode[]
                ? [InferShape<First>[], ...TypedResults<Rest>]
                : [InferShape<First>[]]
            : never
        : [];

/**
 * Helper type to extract a single result set result
 */
export type TypedResult<S extends ShapeNode> = InferShape<S>[];

/**
 * Type-safe cast helper for result set results
 */
export function asTypedResults<S extends readonly ShapeNode[]>(
    results: any
): TypedResults<S> {
    return results as TypedResults<S>;
}
