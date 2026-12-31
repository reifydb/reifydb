// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { defineConfig, mergeConfig } from 'vitest/config';
import shared from '../vitest.shared';
import { resolve } from 'path';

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
            '.git/**',
            '.vscode/**'
        ],

        coverage: {
            provider: 'v8',
            reporter: ['text', 'json', 'html', 'lcov'],
            reportsDirectory: './coverage',
            exclude: [
                'tests/**',
                'dist/**',
                'node_modules/**',
                'src/**/*.d.ts',
                'src/**/*.test.ts',
                'src/**/*.spec.ts',
                'vitest.config.ts',
                'vitest.*.config.ts'
            ],
            thresholds: {
                global: {
                    branches: 80,
                    functions: 80,
                    lines: 80,
                    statements: 80
                }
            }
        },

        reporters: process.env.CI ? ['junit', 'github-actions'] : ['verbose'],
        outputFile: {
            junit: './test-results/junit.xml'
        },

        env: {
            NODE_ENV: 'test',
        }
    },

    resolve: {
        alias: {
            '@reifydb/core': resolve(__dirname, './src/index.ts'),
            '@': resolve(__dirname, './src'),
            '@tests': resolve(__dirname, './tests')
        }
    },

    esbuild: {
        target: 'node16'
    }
}));
