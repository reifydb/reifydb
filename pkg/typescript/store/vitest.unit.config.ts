// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {defineConfig, mergeConfig} from 'vitest/config';
import shared from '../vitest.shared';
import {resolve} from 'path';

export default mergeConfig(shared, defineConfig({
    test: {
        globals: true,
        environment: 'node',
        testTimeout: 100,
        hookTimeout: 100,
        teardownTimeout: 100,

        include: [
            'tests/**/*.{test,spec}.{js,mjs,cjs,ts,mts,cts,jsx,tsx}',
        ],
        exclude: [
            'node_modules/**',
            'dist/**',
            'tests/integration/**',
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
