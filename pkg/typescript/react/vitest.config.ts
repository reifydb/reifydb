// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {defineConfig, mergeConfig} from 'vitest/config';
import shared from '../vitest.shared';
import {resolve} from 'path';

export default mergeConfig(shared, defineConfig({
    test: {
        globals: true,
        environment: 'happy-dom',
        hookTimeout: 10000,
        testTimeout: 15000,
        teardownTimeout: 1000,

        include: [
            'tests/integration/**/*.{test,spec,tap}.{js,mjs,cjs,ts,mts,cts,jsx,tsx}',
        ],
        exclude: [
            'node_modules/**',
            'dist/**',
        ],

        pool: 'threads',
        poolOptions: {
            threads: {
                singleThread: false
            }
        },
        fileParallelism: false,

        retry: 2,
        reporters: process.env.CI
            ? ['verbose', 'github-actions', 'junit']
            : ['verbose'],
        outputFile: {
            junit: './test-results/integration-junit.xml'
        },

        env: {
            NODE_ENV: 'test',
            REIFYDB_WS_URL: process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090',
            REIFYDB_HTTP_URL: process.env.REIFYDB_HTTP_URL || 'http://127.0.0.1:18091',
            REIFYDB_TOKEN: 'mysecrettoken',
        },

        environmentOptions: {
            happyDOM: {
                settings: {
                    fetch: {
                        disableSameOriginPolicy: true,
                    },
                },
            },
        }
    },

    resolve: {
        alias: {
            '@': resolve(__dirname, './src'),
            '@tests': resolve(__dirname, './tests'),
            '@reifydb/react': resolve(__dirname, './src/index.ts')
        }
    },

    esbuild: {
        target: 'es2020'
    }
}));