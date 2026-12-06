// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {validateShape} from '../../src/shape/validator';
import {ShapeNode} from '../../src/shape';
import {
    BoolValue, Int32Value, Float64Value, Utf8Value,
    DateValue, DateTimeValue, TimeValue, DurationValue,
    Uuid4Value, Uuid7Value, BlobValue, NoneValue, DecimalValue, Option,
} from '../../src/value';
import {ForeignOption, unbrandedOption} from '../foreign-option';

describe('validateShape', () => {
    describe('primitive kind — correct types', () => {
        it('should validate Boolean with boolean value', () => {
            expect(validateShape({kind: 'primitive', type: 'Bool'}, true)).toBe(true);
            expect(validateShape({kind: 'primitive', type: 'Bool'}, false)).toBe(true);
        });

        it('should validate numeric types with number value', () => {
            const numericTypes = ['Float32', 'Float64', 'Int8', 'Int16', 'Int32'];
            for (const type of numericTypes) {
                expect(validateShape({kind: 'primitive', type}, 42)).toBe(true);
            }
        });

        it('should validate bigint types with bigint or number', () => {
            const bigint_types = ['Int64', 'Int128', 'Uint64', 'Uint128'];
            for (const type of bigint_types) {
                expect(validateShape({kind: 'primitive', type}, BigInt(42))).toBe(true);
                expect(validateShape({kind: 'primitive', type}, 42)).toBe(true);
            }
        });

        it('should validate unsigned types with non-negative number', () => {
            const unsignedTypes = ['Uint8', 'Uint16', 'Uint32'];
            for (const type of unsignedTypes) {
                expect(validateShape({kind: 'primitive', type}, 42)).toBe(true);
            }
        });

        it('should validate string types with string value', () => {
            const stringTypes = ['Utf8', 'Time', 'Duration', 'Uuid4', 'Uuid7'];
            for (const type of stringTypes) {
                expect(validateShape({kind: 'primitive', type}, 'test')).toBe(true);
            }
        });

        it('should validate Date with Date instance or string', () => {
            expect(validateShape({kind: 'primitive', type: 'Date'}, new Date())).toBe(true);
            expect(validateShape({kind: 'primitive', type: 'Date'}, '2024-03-15')).toBe(true);
        });

        it('should validate DateTime with Date instance or string', () => {
            expect(validateShape({kind: 'primitive', type: 'DateTime'}, new Date())).toBe(true);
            expect(validateShape({kind: 'primitive', type: 'DateTime'}, '2024-03-15T10:30:00Z')).toBe(true);
        });

        it('should validate Blob with Uint8Array or ArrayBuffer', () => {
            expect(validateShape({kind: 'primitive', type: 'Blob'}, new Uint8Array([1, 2]))).toBe(true);
            expect(validateShape({kind: 'primitive', type: 'Blob'}, new ArrayBuffer(4))).toBe(true);
        });

        it('should validate None with undefined', () => {
            expect(validateShape({kind: 'primitive', type: 'None'}, undefined)).toBe(true);
        });

        it('should validate None with null', () => {
            expect(validateShape({kind: 'primitive', type: 'None'}, null)).toBe(true);
        });
    });

    describe('primitive kind — wrong types', () => {
        it('should reject Boolean with non-boolean', () => {
            expect(validateShape({kind: 'primitive', type: 'Bool'}, 42)).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Bool'}, 'true')).toBe(false);
        });

        it('should reject Int32 with non-number', () => {
            expect(validateShape({kind: 'primitive', type: 'Int32'}, 'hello')).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Int32'}, true)).toBe(false);
        });

        it('should reject Utf8 with non-string', () => {
            expect(validateShape({kind: 'primitive', type: 'Utf8'}, 42)).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Utf8'}, true)).toBe(false);
        });

        it('should reject Blob with non-Uint8Array/ArrayBuffer', () => {
            expect(validateShape({kind: 'primitive', type: 'Blob'}, 'binary')).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Blob'}, [1, 2, 3])).toBe(false);
        });

        it('should reject unsigned types with negative values', () => {
            expect(validateShape({kind: 'primitive', type: 'Uint8'}, -1)).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Uint16'}, -100)).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'Uint32'}, -1)).toBe(false);
        });

        it('should reject None with any non-null/undefined value', () => {
            expect(validateShape({kind: 'primitive', type: 'None'}, 42)).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'None'}, 'hello')).toBe(false);
            expect(validateShape({kind: 'primitive', type: 'None'}, false)).toBe(false);
        });
    });

    describe('value kind', () => {
        it('should validate Value instance with matching type', () => {
            expect(validateShape({kind: 'value', type: 'Int32'}, new Int32Value(42))).toBe(true);
            expect(validateShape({kind: 'value', type: 'Bool'}, new BoolValue(true))).toBe(true);
            expect(validateShape({kind: 'value', type: 'Utf8'}, new Utf8Value('hello'))).toBe(true);
            expect(validateShape({kind: 'value', type: 'Float64'}, new Float64Value(3.14))).toBe(true);
        });

        it('should reject Value instance with wrong type', () => {
            expect(validateShape({kind: 'value', type: 'Int32'}, new Utf8Value('hello'))).toBe(false);
            expect(validateShape({kind: 'value', type: 'Bool'}, new Int32Value(42))).toBe(false);
        });

        it('should reject raw JS values', () => {
            expect(validateShape({kind: 'value', type: 'Int32'}, 42)).toBe(false);
            expect(validateShape({kind: 'value', type: 'Bool'}, true)).toBe(false);
            expect(validateShape({kind: 'value', type: 'Utf8'}, 'hello')).toBe(false);
        });

        it('should validate None value kind with null/undefined', () => {
            expect(validateShape({kind: 'value', type: 'None'}, null)).toBe(true);
            expect(validateShape({kind: 'value', type: 'None'}, undefined)).toBe(true);
        });

        it('should reject null/undefined for non-None value kind', () => {
            expect(validateShape({kind: 'value', type: 'Int32'}, null)).toBe(false);
            expect(validateShape({kind: 'value', type: 'Int32'}, undefined)).toBe(false);
        });

        it('should validate NoneValue instance for None value kind', () => {
            expect(validateShape({kind: 'value', type: 'None'}, new NoneValue())).toBe(true);
        });
    });

    describe('option kind', () => {
        const shape: ShapeNode = {kind: 'option', inner: {kind: 'primitive', type: 'Int32'}};

        it('should accept a None of any type, since the shape says nothing about which layer is missing', () => {
            expect(validateShape(shape, Option.none('Int32'))).toBe(true);
            expect(validateShape(shape, Option.none('Utf8'))).toBe(true);
        });

        it('should accept a Some whose value matches the inner shape', () => {
            expect(validateShape(shape, Option.some(42))).toBe(true);
        });

        it('should reject a Some whose value does not match the inner shape', () => {
            expect(validateShape(shape, Option.some('hello'))).toBe(false);
        });

        it('should reject a bare value, undefined and null, since an option field is always an Option', () => {
            expect(validateShape(shape, 42)).toBe(false);
            expect(validateShape(shape, undefined)).toBe(false);
            expect(validateShape(shape, null)).toBe(false);
        });

        it('should accept an Option from another copy of the module and still check its value', () => {
            expect(validateShape(shape, ForeignOption.some(42))).toBe(true);
            expect(validateShape(shape, ForeignOption.none('Int32'))).toBe(true);
            expect(validateShape(shape, ForeignOption.some('hello'))).toBe(false);
        });

        it('should reject an unbranded object shaped like an Option', () => {
            expect(validateShape(shape, unbrandedOption(42))).toBe(false);
        });

        it('should check every layer of a nested option', () => {
            const nested: ShapeNode = {kind: 'option', inner: shape};
            expect(validateShape(nested, Option.some(Option.some(1)))).toBe(true);
            expect(validateShape(nested, Option.some(Option.none('Int32')))).toBe(true);
            expect(validateShape(nested, Option.some(Option.some('x')))).toBe(false);
            expect(validateShape(nested, Option.some(1))).toBe(false);
        });
    });

    describe('object kind', () => {
        it('should validate object with correct fields', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {
                    name: {kind: 'primitive', type: 'Utf8'},
                    age: {kind: 'primitive', type: 'Int32'},
                }
            };
            expect(validateShape(shape, {name: 'Alice', age: 30})).toBe(true);
        });

        it('should reject object with wrong field types', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {
                    name: {kind: 'primitive', type: 'Utf8'},
                    age: {kind: 'primitive', type: 'Int32'},
                }
            };
            expect(validateShape(shape, {name: 'Alice', age: 'not a number'})).toBe(false);
        });

        it('should validate object with option fields', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {
                    name: {kind: 'primitive', type: 'Utf8'},
                    nickname: {kind: 'option', inner: {kind: 'primitive', type: 'Utf8'}},
                }
            };
            expect(validateShape(shape, {name: 'Alice', nickname: Option.none('Utf8')})).toBe(true);
            expect(validateShape(shape, {name: 'Alice', nickname: Option.some('Ali')})).toBe(true);
            expect(validateShape(shape, {name: 'Alice', nickname: undefined})).toBe(false);
        });

        it('should reject null', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {name: {kind: 'primitive', type: 'Utf8'}}
            };
            expect(validateShape(shape, null)).toBe(false);
        });

        it('should reject non-object', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {name: {kind: 'primitive', type: 'Utf8'}}
            };
            expect(validateShape(shape, 'not an object')).toBe(false);
        });
    });

    describe('array kind', () => {
        it('should validate array with correct item types', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(validateShape(shape, [1, 2, 3])).toBe(true);
        });

        it('should reject array with wrong item types', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(validateShape(shape, [1, 'two', 3])).toBe(false);
        });

        it('should reject non-array', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(validateShape(shape, 'not an array')).toBe(false);
        });

        it('should validate empty array', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(validateShape(shape, [])).toBe(true);
        });
    });

    describe('unknown kind', () => {
        it('should return false for unknown shape kind', () => {
            const shape = {kind: 'unknown'} as any;
            expect(validateShape(shape, 42)).toBe(false);
        });
    });
});
