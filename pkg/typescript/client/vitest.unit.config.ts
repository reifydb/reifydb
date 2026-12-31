// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {defineConfig, mergeConfig} from 'vitest/config';
import shared from '../vitest.shared';
import {resolve} from 'path';

export default mergeConfig(shared, defineConfig({
    test: {
        globals: true,
        environment: 'node',
        testTimeout: 5000,
        hookTimeout: 5000,
        teardownTimeout: 1000,

        include: [
            'tests/**/*.{test,spec}.{js,mjs,cjs,ts,mts,cts,jsx,tsx}',
        ],
        exclude: [
            'node_modules/**',
            'dist/**',
            'tests/integration/**',
            ...(process.env.REIFYDB_TEST_WASM === 'skip' ? ['tests/conformance.test.ts'] : []),
        ],

        reporters: process.env.CI ? ['junit', 'github-actions'] : ['verbose'],
        outputFile: {
            junit: './test-results/unit-junit.xml'
        },

        env: {
            NODE_ENV: 'test',
        }
    },

    resolve: {
        alias: {
            '@': resolve(__dirname, './src'),
            '@tests': resolve(__dirname, './tests')
        }
    },

    esbuild: {
        target: 'es2020'
    }
}));
