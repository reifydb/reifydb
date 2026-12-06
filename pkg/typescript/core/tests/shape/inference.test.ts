// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expectTypeOf, it} from 'vitest';
import {Shape} from '../../src/shape/builder';
import {InferShape} from '../../src/shape';
import {Int32Value, Option} from '../../src/value';

describe('InferShape', () => {
    it('maps a nested option to a nested Option type', () => {
        const shape = Shape.option(Shape.option(Shape.int32Value()));
        expectTypeOf<InferShape<typeof shape>>().toEqualTypeOf<Option<Option<Int32Value>>>();
        const row = Shape.object({n: Shape.option(Shape.int32())});
        expectTypeOf<InferShape<typeof row>>().toEqualTypeOf<{n: Option<number>}>();
    });
});
