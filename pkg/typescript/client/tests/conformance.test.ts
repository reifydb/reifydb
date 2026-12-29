// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { beforeAll, describe, expect, it } from "vitest";
import { rbcf } from "../src/rbcf";
import * as path from "path";
import * as fs from "fs";
import init, { encode_rbcf_fixture } from "../../wasm/wasm/reifydb_webassembly.js";
import { wasmBytes } from "../../wasm/src/load";

describe("RBCF Conformance", () => {
    beforeAll(async () => {
        await init({ module_or_path: await wasmBytes() });
    }, 30_000);

    const conformanceRoot = path.resolve(__dirname, "../../../test/conformance/wire-format");

    if (!fs.existsSync(conformanceRoot)) {
        throw new Error(`Conformance directory not found at ${conformanceRoot}`);
    }

    const encodings = fs.readdirSync(conformanceRoot).filter(f => 
        fs.statSync(path.join(conformanceRoot, f)).isDirectory()
    );

    for (const encoding of encodings) {
        describe(`Encoding: ${encoding}`, () => {
            const encodingDir = path.join(conformanceRoot, encoding);
            const typeFiles = fs.readdirSync(encodingDir).filter(f => f.endsWith(".json"));

            for (const typeFile of typeFiles) {
                const typeName = path.basename(typeFile, ".json");
                
                it(`should correctly decode ${typeName} with ${encoding} encoding`, () => {
                    const filePath = path.join(encodingDir, typeFile);
                    const cases = JSON.parse(fs.readFileSync(filePath, "utf-8"));

                    for (const [index, testCase] of cases.entries()) {
                        const resultsJson = JSON.stringify(testCase.results);
                        
                        // 1. Get golden bytes from Rust implementation via WASM
                        const goldenBytes = encode_rbcf_fixture(resultsJson, encoding);
                        
                        // 2. Decode using TypeScript implementation
                        const decodedResults = rbcf.decode(goldenBytes);

                        // 3. Assert equality
                        // Normalize result sets for comparison (handle row_numbers stringification, empty metadata arrays, and float precision)
                        const normalize = (results: any[]) => results.map((f: any) => ({
                            columns: f.columns.map((c: any) => {
                                if (c.type.value_type === "Float32") {
                                    return {
                                        ...c,
                                        payload: c.payload.map((v: string) => v === "⟪none⟫" ? v : Math.fround(Number(v)))
                                    };
                                }
                                if (c.type.value_type === "Float64") {
                                    return {
                                        ...c,
                                        payload: c.payload.map((v: string) => v === "⟪none⟫" ? v : Number(v))
                                    };
                                }
                                return c;
                            }),
                            row_numbers: (f.row_numbers || []).map((n: any) => String(n)),
                            created_at: f.created_at || [],
                            updated_at: f.updated_at || [],
                        }));

                        const normalizedExpected = normalize(testCase.results);
                        const itemType = (t: any) =>
                            t?.Option !== undefined ? { value_type: t.Option, optional: true } : { value_type: t, optional: false };
                        const normalizedDecoded = normalize(decodedResults.map((f: any) => ({
                            ...f,
                            columns: f.columns.map((c: any) => ({ ...c, type: itemType(c.type) })),
                        })));

                        try {
                            expect(normalizedDecoded).toEqual(normalizedExpected);
                        } catch (e) {
                            console.error(`Mismatch in ${encoding}/${typeFile} case ${index}`);
                            throw e;
                        }
                    }
                });
            }
        });
    }
});
