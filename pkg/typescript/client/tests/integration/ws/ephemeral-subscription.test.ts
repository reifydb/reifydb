// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, it, expect, beforeAll, beforeEach, afterEach } from 'vitest';
import { Client, WsClient } from '../../../src';
import { Shape } from '@reifydb/core';
import { waitForDatabase } from '../setup';
import {
    createTestTableName,
    createTestTable,
    waitForCallback,
    createCallbackTracker
} from './ephemeral-subscription-helpers';

describe('WebSocket Subscriptions', () => {
    let wsClient: WsClient;
    const testUrl = process.env.REIFYDB_WS_URL || 'ws://localhost:18090';

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    beforeEach(async () => {
        wsClient = await Client.connectWs(testUrl, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN,
            reconnectDelayMs: 100  // Fast reconnection for tests
        });
    }, 15000);

    afterEach(async () => {
        if (wsClient) {
            wsClient.disconnect();
        }
    });

    describe('Basic Subscription Flow', () => {
        it('should successfully subscribe to a query', async () => {
            const tableName = createTestTableName('sub_basic');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8',
                'value Int32'
            ]);

            const tracker = createCallbackTracker();
            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape: Shape.object({
                    id: Shape.float64(),
                    name: Shape.utf8(),
                    value: Shape.float64()
                }),
                callbacks: {
                    onInsert: tracker.callback
                }
            }]);

            expect(ephemeralSubscriptionId).toBeDefined();
            expect(typeof ephemeralSubscriptionId).toBe('string');
            expect(ephemeralSubscriptionId.length).toBeGreaterThan(0);

            // Verify subscription is active
            const subscriptions = (wsClient as any).subscriptions;
            expect(subscriptions.has(ephemeralSubscriptionId)).toBe(true);

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should successfully unsubscribe from a subscription', async () => {
            const tableName = createTestTableName('sub_unsub');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const tracker = createCallbackTracker();
            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape: Shape.object({
                    id: Shape.float64(),
                    name: Shape.utf8()
                }),
                callbacks: {
                    onInsert: tracker.callback
                }
            }]);

            expect(ephemeralSubscriptionId).toBeDefined();

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);

            // Verify subscription is removed
            const subscriptions = (wsClient as any).subscriptions;
            expect(subscriptions.has(ephemeralSubscriptionId)).toBe(false);
        }, 10000);

        it('should receive INSERT notifications', async () => {
            const tableName = createTestTableName('sub_insert');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8',
                'value Int32'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8(),
                value: Shape.float64()
            });

            const { promise, callback } = waitForCallback(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: callback
                }
            }]);

            // Insert data after subscription is established
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'test', value: 100 }]`,
                null,
                []
            );

            const rows = await promise;

            expect(rows).toBeDefined();
            expect(rows.length).toBe(1);
            expect(rows[0].id).toBe(1);
            expect(rows[0].name).toBe('test');
            expect(rows[0].value).toBe(100);
            // the op rides the result set, so it must never surface as a row key
            //@ts-ignore
            expect(rows[0]._op).toBeUndefined();
            // #rownum is the server's identity for the row; `id` is a user column and cannot stand in for it
            expect(rows[0]["#rownum"]).toEqual(expect.any(Number));

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);
    });

    describe('Operation Callbacks', () => {
        it('should invoke onInsert callback for INSERT operations', async () => {
            const tableName = createTestTableName('sub_op_insert');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const insertTracker = createCallbackTracker(shape);
            const updateTracker = createCallbackTracker(shape);
            const removeTracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: insertTracker.callback,
                    onUpdate: updateTracker.callback,
                    onRemove: removeTracker.callback
                }
            }]);

            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }]`,
                null,
                []
            );

            await insertTracker.waitForCall();

            expect(insertTracker.getCallCount()).toBe(1);
            expect(insertTracker.getAllRows().length).toBe(2);
            expect(updateTracker.getCallCount()).toBe(0);
            expect(removeTracker.getCallCount()).toBe(0);

            // Verify actual row data
            const rows = insertTracker.getAllRows();
            const alice = rows.find(r => r.id === 1);
            const bob = rows.find(r => r.id === 2);
            expect(alice).toBeDefined();
            expect(alice?.name).toBe('alice');
            expect(bob).toBeDefined();
            expect(bob?.name).toBe('bob');

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should invoke onUpdate callback for UPDATE operations', async () => {
            const tableName = createTestTableName('sub_op_update');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const insertTracker = createCallbackTracker(shape);
            const updateTracker = createCallbackTracker(shape);
            const removeTracker = createCallbackTracker(shape);

            // Subscribe to empty table FIRST
            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: insertTracker.callback,
                    onUpdate: updateTracker.callback,
                    onRemove: removeTracker.callback
                }
            }]);

            // Now insert initial data
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }]`,
                null,
                []
            );
            await insertTracker.waitForCall();

            // Verify inserts were received
            expect(insertTracker.getCallCount()).toBe(1);
            expect(insertTracker.getAllRows().length).toBe(2);

            // Clear insert tracker before testing updates
            insertTracker.clear();

            // Update data
            await wsClient.command(
                `UPDATE test::${tableName} { name: 'alice_updated' } FILTER id == 1`,
                null,
                []
            );

            await updateTracker.waitForCall();

            expect(insertTracker.getCallCount()).toBe(0);
            expect(updateTracker.getCallCount()).toBe(1);
            expect(updateTracker.getAllRows().length).toBe(1);
            expect(removeTracker.getCallCount()).toBe(0);

            // Verify update data
            const updateRows = updateTracker.getAllRows();
            const updatedRow = updateRows.find(r => r.id === 1);
            expect(updatedRow).toBeDefined();
            expect(updatedRow?.name).toBe('alice_updated');

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should invoke onRemove callback for REMOVE operations', async () => {
            const tableName = createTestTableName('sub_op_remove');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const insertTracker = createCallbackTracker(shape);
            const updateTracker = createCallbackTracker(shape);
            const removeTracker = createCallbackTracker(shape);

            // Subscribe to empty table FIRST
            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: insertTracker.callback,
                    onUpdate: updateTracker.callback,
                    onRemove: removeTracker.callback
                }
            }]);

            // Now insert initial data
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }]`,
                null,
                []
            );
            await insertTracker.waitForCall();

            // Verify inserts were received
            expect(insertTracker.getCallCount()).toBe(1);
            expect(insertTracker.getAllRows().length).toBe(2);

            // Clear insert tracker before testing deletes
            insertTracker.clear();

            // Delete data
            await wsClient.command(
                `DELETE test::${tableName} FILTER id == 1`,
                null,
                []
            );

            await removeTracker.waitForCall();

            expect(insertTracker.getCallCount()).toBe(0);
            expect(updateTracker.getCallCount()).toBe(0);
            expect(removeTracker.getCallCount()).toBe(1);
            expect(removeTracker.getAllRows().length).toBe(1);

            // Verify remove data
            const removeRows = removeTracker.getAllRows();
            const removedRow = removeRows.find(r => r.id === 1);
            expect(removedRow).toBeDefined();
            expect(removedRow?.name).toBe('alice');

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should handle multiple operation types in sequence', async () => {
            const tableName = createTestTableName('sub_op_multi');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const insertTracker = createCallbackTracker(shape);
            const updateTracker = createCallbackTracker(shape);
            const removeTracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: insertTracker.callback,
                    onUpdate: updateTracker.callback,
                    onRemove: removeTracker.callback
                }
            }]);

            // Insert
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'alice' }]`,
                null,
                []
            );
            await insertTracker.waitForCall();

            // Update
            await wsClient.command(
                `UPDATE test::${tableName} { name: 'alice_updated' } FILTER id == 1`,
                null,
                []
            );
            await updateTracker.waitForCall();

            // Remove
            await wsClient.command(
                `DELETE test::${tableName} FILTER id == 1`,
                null,
                []
            );
            await removeTracker.waitForCall();

            expect(insertTracker.getCallCount()).toBe(1);
            expect(insertTracker.getAllRows().length).toBe(1);
            expect(updateTracker.getCallCount()).toBe(1);
            expect(updateTracker.getAllRows().length).toBe(1);
            expect(removeTracker.getCallCount()).toBe(1);
            expect(removeTracker.getAllRows().length).toBe(1);

            // Verify insert data
            const insertRows = insertTracker.getAllRows();
            const insertedRow = insertRows.find(r => r.id === 1);
            expect(insertedRow).toBeDefined();
            expect(insertedRow?.name).toBe('alice');

            // Verify update data
            const updateRows = updateTracker.getAllRows();
            const updatedRow = updateRows.find(r => r.id === 1);
            expect(updatedRow).toBeDefined();
            expect(updatedRow?.name).toBe('alice_updated');

            // Verify remove data
            const removeRows = removeTracker.getAllRows();
            const removedRow = removeRows.find(r => r.id === 1);
            expect(removedRow).toBeDefined();
            expect(removedRow?.name).toBe('alice_updated');

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should batch consecutive rows of same operation type', async () => {
            const tableName = createTestTableName('sub_op_batch');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const insertTracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: insertTracker.callback
                }
            }]);

            // Insert 10 rows at once
            const rows = Array.from({ length: 10 }, (_, i) => ({ id: i + 1, name: `user${i + 1}` }));
            await wsClient.command(
                `INSERT test::${tableName} FROM ${JSON.stringify(rows)}`,
                null,
                []
            );

            await insertTracker.waitForCall();

            // Should be batched into one call with all 10 rows
            expect(insertTracker.getCallCount()).toBe(1);
            expect(insertTracker.getAllRows().length).toBe(10);

            // Verify all 10 user rows
            const insertedRows = insertTracker.getAllRows();
            for (let i = 0; i < 10; i++) {
                const row = insertedRows.find(r => r.id === i + 1);
                expect(row).toBeDefined();
                expect(row?.name).toBe(`user${i + 1}`);
            }

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);
    });

    describe('Shape Transformation', () => {
        it('should transform rows using provided shape', async () => {
            const tableName = createTestTableName('sub_shape_prim');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8',
                'value Int32'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8(),
                value: Shape.float64()
            });

            const { promise, callback } = waitForCallback(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: callback
                }
            }]);

            await wsClient.command(
                `INSERT test::${tableName} [{ id: 42, name: 'test', value: 100 }]`,
                null,
                []
            );

            const rows = await promise;

            expect(rows[0].id).toBe(42);
            expect(typeof rows[0].id).toBe('number');
            expect(rows[0].name).toBe('test');
            expect(typeof rows[0].name).toBe('string');
            expect(rows[0].value).toBe(100);
            expect(typeof rows[0].value).toBe('number');

            // Should not have Value objects (check for .value property instead of valueOf)
            //@ts-ignore
            expect(rows[0].id.value).toBeUndefined();

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should handle value shape types', async () => {
            const tableName = createTestTableName('sub_shape_val');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.int32Value(),
                name: Shape.utf8Value()
            });

            const { promise, callback } = waitForCallback(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: callback
                }
            }]);

            await wsClient.command(
                `INSERT test::${tableName} [{ id: 42, name: 'test' }]`,
                null,
                []
            );

            const rows = await promise;

            // Should have Value objects
            expect(rows[0].id.value).toBe(42);
            expect(rows[0].name.value).toBe('test');

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);
    });

    describe('Concurrent Subscriptions', () => {
        it('should handle multiple concurrent subscriptions', async () => {
            const table1 = createTestTableName('sub_conc_1');
            const table2 = createTestTableName('sub_conc_2');

            await createTestTable(wsClient, table1, ['id Int32', 'name Utf8']);
            await createTestTable(wsClient, table2, ['id Int32', 'value Int32']);

            const shape1 = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const shape2 = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker1 = createCallbackTracker(shape1);
            const tracker2 = createCallbackTracker(shape2);

            const [sub1] = await wsClient.ephemeralSubscribe([{ rql: `from test::${table1}`, params: null, shape: shape1, callbacks: {
                onInsert: tracker1.callback
            } }]);

            const [sub2] = await wsClient.ephemeralSubscribe([{ rql: `from test::${table2}`, params: null, shape: shape2, callbacks: {
                onInsert: tracker2.callback
            } }]);

            // Insert into table 1
            await wsClient.command(
                `INSERT test::${table1} [{ id: 1, name: 'alice' }]`,
                null,
                []
            );
            await tracker1.waitForCall();

            // Insert into table 2
            await wsClient.command(
                `INSERT test::${table2} [{ id: 2, value: 200 }]`,
                null,
                []
            );
            await tracker2.waitForCall();

            expect(tracker1.getCallCount()).toBe(1);
            expect(tracker1.getAllRows().length).toBe(1);
            expect(tracker1.getAllRows()[0].name).toBe('alice');

            expect(tracker2.getCallCount()).toBe(1);
            expect(tracker2.getAllRows().length).toBe(1);
            expect(tracker2.getAllRows()[0].value).toBe(200);

            await wsClient.ephemeralUnsubscribe([sub1]);
            await wsClient.ephemeralUnsubscribe([sub2]);
        }, 15000);

        it('should handle 5+ concurrent subscriptions', async () => {
            const tables = Array.from({ length: 5 }, (_, i) =>
                createTestTableName(`sub_conc_${i}`)
            );

            // Create all tables
            await Promise.all(
                tables.map(table =>
                    createTestTable(wsClient, table, ['id Int32', 'value Int32'])
                )
            );

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const trackers = tables.map(() => createCallbackTracker(shape));

            // Subscribe to all tables
            const subscriptions = await Promise.all(
                tables.map((table, i) =>
                    wsClient.ephemeralSubscribe([{ rql: `from test::${table}`, params: null, shape, callbacks: {
                        onInsert: trackers[i].callback
                    } }])
                )
            );

            // Insert into all tables
            await Promise.all(
                tables.map((table, i) =>
                    wsClient.command(
                        `INSERT test::${table} [{ id: ${i}, value: ${i * 100} }]`,
                        null,
                        []
                )
                )
            );

            // Wait for all callbacks
            await Promise.all(trackers.map(t => t.waitForCall()));

            // Verify all callbacks fired
            for (let i = 0; i < 5; i++) {
                expect(trackers[i].getCallCount()).toBe(1);
                expect(trackers[i].getAllRows().length).toBe(1);
                expect(trackers[i].getAllRows()[0].id).toBe(i);
                expect(trackers[i].getAllRows()[0].value).toBe(i * 100);
            }

            // Cleanup subscriptions
            await Promise.all(subscriptions.map(sub => wsClient.ephemeralUnsubscribe(sub)));
        }, 15000);
    });

    describe('Reconnection Behavior', () => {
        it('should resubscribe to active subscriptions after reconnection', async () => {
            const tableName = createTestTableName('sub_reconn');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'name Utf8'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                name: Shape.utf8()
            });

            const tracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: {
                    onInsert: tracker.callback
                }
            }]);

            expect(ephemeralSubscriptionId).toBeDefined();

            // Force disconnect
            const socket = (wsClient as any).socket;
            socket.close();

            // Wait for reconnection to complete
            await new Promise(resolve => setTimeout(resolve, 300));

            // Insert new data
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, name: 'after_reconnect' }]`,
                null,
                []
            );

            await tracker.waitForCall();

            // Should have received the callback after reconnection
            expect(tracker.getCallCount()).toBe(1);
            expect(tracker.getAllRows().length).toBe(1);
            const rows = tracker.getAllRows();
            const reconnectRow = rows.find(r => r.id === 1);
            expect(reconnectRow).toBeDefined();
            expect(reconnectRow?.name).toBe('after_reconnect');
        }, 15000);

        it('should maintain callback references after reconnection', async () => {
            const tableName = createTestTableName('sub_reconn_cb');
            await createTestTable(wsClient, tableName, [
                'id Int32',
                'value Int32'
            ]);

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            // Insert before disconnect
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, value: 100 }]`,
                null,
                []
            );
            await tracker.waitForCall();

            // Verify first insert
            expect(tracker.getCallCount()).toBe(1);
            expect(tracker.getAllRows()[0].id).toBe(1);
            expect(tracker.getAllRows()[0].value).toBe(100);

            const callsBeforeReconnect = tracker.getCallCount();

            // Force disconnect and reconnect
            (wsClient as any).socket.close();

            // Wait for reconnection to complete
            await new Promise(resolve => setTimeout(resolve, 300));

            // Insert after reconnect
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 2, value: 200 }]`,
                null,
                []
            );
            // Reconnection replays the row the subscription already delivered, so waiting for one more
            // callback can be satisfied by that replay while the second insert is still in flight.
            await tracker.waitForRowMatching(r => r.id === 2);

            // Verify callback was invoked again after reconnection
            expect(tracker.getCallCount()).toBeGreaterThan(callsBeforeReconnect);
            // Verify the second insert data by finding it by ID
            const allRows = tracker.getAllRows();
            const secondInsert = allRows.find(r => r.id === 2);
            expect(secondInsert).toBeDefined();
            expect(secondInsert?.value).toBe(200);
        }, 15000);

        it('should handle multiple subscriptions during reconnection', async () => {
            const tables = [
                createTestTableName('sub_reconn_m1'),
                createTestTableName('sub_reconn_m2'),
                createTestTableName('sub_reconn_m3')
            ];

            await Promise.all(
                tables.map(table =>
                    createTestTable(wsClient, table, ['id Int32', 'value Int32'])
                )
            );

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const trackers = tables.map(() => createCallbackTracker(shape));

            // Subscribe to all tables
            await Promise.all(
                tables.map((table, i) =>
                    wsClient.ephemeralSubscribe([{ rql: `from test::${table}`, params: null, shape, callbacks: {
                        onInsert: trackers[i].callback
                    } }])
                )
            );

            // Force disconnect
            (wsClient as any).socket.close();

            // Wait for reconnection to complete
            await new Promise(resolve => setTimeout(resolve, 300));

            // Insert into all tables
            await Promise.all(
                tables.map((table, i) =>
                    wsClient.command(
                        `INSERT test::${table} [{ id: ${i}, value: ${i * 100} }]`,
                        null,
                        []
                    )
                )
            );

            await Promise.all(trackers.map(t => t.waitForCall()));

            // All callbacks should still work
            for (let i = 0; i < 3; i++) {
                expect(trackers[i].getCallCount()).toBe(1);
                expect(trackers[i].getAllRows().length).toBe(1);
                expect(trackers[i].getAllRows()[0].id).toBe(i);
                expect(trackers[i].getAllRows()[0].value).toBe(i * 100);
            }
        }, 20000);
    });

    describe('Error Handling', () => {
        it('should reject subscription with invalid query', async () => {
            try {
                await wsClient.ephemeralSubscribe([{
                    rql: 'INVALID RQL SYNTAX HERE',
                    params: null,
                    shape: undefined,
                    callbacks: { onInsert: () => {} }
                }]);
                expect.fail('Should have rejected');
            } catch (err: any) {
                expect(err).toBeDefined();
                // Should be a ReifyError with diagnostic information
                expect(err.message || err.toString()).toBeTruthy();
            }
        }, 10000);

        it('should reject subscription to non-existent table', async () => {
            const nonExistentTable = 'table_that_does_not_exist_' + Date.now();

            try {
                await wsClient.ephemeralSubscribe([{
                    rql: `from ${nonExistentTable}`,
                    params: null,
                    shape: undefined,
                    callbacks: { onInsert: () => {} }
                }]);
                expect.fail('Should have rejected');
            } catch (err: any) {
                expect(err).toBeDefined();
                expect(err.message || err.toString()).toBeTruthy();
            }
        }, 10000);

        it('should handle unsubscribe with invalid subscription ID', async () => {
            const fakeId = 'fake-subscription-id-' + Date.now();

            try {
                await wsClient.ephemeralUnsubscribe([fakeId]);
                // May or may not throw depending on server implementation
                // If it doesn't throw, that's also acceptable
            } catch (err: any) {
                // If it throws, just verify we got an error
                expect(err).toBeDefined();
            }
        }, 10000);
    });

    describe('Cleanup', () => {
        it('should clean up subscriptions on disconnect', async () => {
            const tableName = createTestTableName('sub_cleanup');
            await createTestTable(wsClient, tableName, ['id Int32']);

            const shape = Shape.object({
                id: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            const subscriptions = (wsClient as any).subscriptions;
            expect(subscriptions.size).toBe(1);

            wsClient.disconnect();

            // Subscriptions should be cleared
            expect(subscriptions.size).toBe(0);
        }, 10000);

        it('should not receive callbacks after unsubscribe', async () => {
            const tableName = createTestTableName('sub_no_cb');
            await createTestTable(wsClient, tableName, ['id Int32', 'value Int32']);

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            // Unsubscribe immediately
            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);

            // Insert data
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, value: 100 }]`,
                null,
                []
            );

            // Small wait to verify no callback fires
            await new Promise(resolve => setTimeout(resolve, 100));

            // Should not have received callback
            expect(tracker.getCallCount()).toBe(0);
        }, 10000);
    });

    describe('Edge Cases', () => {
        it('should handle empty result sets', async () => {
            const tableName = createTestTableName('sub_empty');
            await createTestTable(wsClient, tableName, ['id Int32', 'value Int32']);

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName} filter { id > 1000 }`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            // Insert data that doesn't match filter
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1, value: 100 }]`,
                null,
                []
            );
            // Small wait to verify no callback fires for non-matching data
            await new Promise(resolve => setTimeout(resolve, 100));

            // Should not trigger callback
            expect(tracker.getCallCount()).toBe(0);

            // Insert data that matches filter
            await wsClient.command(
                `INSERT test::${tableName} [{ id: 1001, value: 200 }]`,
                null,
                []
            );
            await tracker.waitForCall();

            // Should trigger callback now
            expect(tracker.getCallCount()).toBe(1);
            expect(tracker.getAllRows().length).toBe(1);

            // Verify matching row data
            const row = tracker.getAllRows()[0];
            expect(row.id).toBe(1001);
            expect(row.value).toBe(200);

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 10000);

        it('should handle large batch of changes', async () => {
            const tableName = createTestTableName('sub_large');
            await createTestTable(wsClient, tableName, ['id Int32', 'value Int32']);

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            // Insert 100 rows
            const rows = Array.from({ length: 100 }, (_, i) => ({ id: i, value: i * 10 }));

            const startTime = Date.now();
            await wsClient.command(
                `INSERT test::${tableName} FROM ${JSON.stringify(rows)}`,
                null,
                []
            );

            await tracker.waitForCall();

            const duration = Date.now() - startTime;

            // Should have received all 100 rows
            const totalRows = tracker.getAllRows().length;
            expect(totalRows).toBe(100);

            // Verify sample rows by finding them by ID
            const resultRows = tracker.getAllRows();
            const row0 = resultRows.find(r => r.id === 0);
            const row49 = resultRows.find(r => r.id === 49);
            const row99 = resultRows.find(r => r.id === 99);

            expect(row0).toBeDefined();
            expect(row0?.value).toBe(0);
            expect(row49).toBeDefined();
            expect(row49?.value).toBe(490);
            expect(row99).toBeDefined();
            expect(row99?.value).toBe(990);

            // Performance check - should complete in reasonable time
            expect(duration).toBeLessThan(3000);

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 15000);

        it('should handle rapid successive changes', async () => {
            const tableName = createTestTableName('sub_rapid');
            await createTestTable(wsClient, tableName, ['id Int32', 'value Int32']);

            const shape = Shape.object({
                id: Shape.float64(),
                value: Shape.float64()
            });

            const tracker = createCallbackTracker(shape);

            const [ephemeralSubscriptionId] = await wsClient.ephemeralSubscribe([{
                rql: `from test::${tableName}`,
                params: null,
                shape,
                callbacks: { onInsert: tracker.callback }
            }]);

            // Fire 10 insert commands rapidly without await
            const promises = Array.from({ length: 10 }, (_, i) =>
                wsClient.command(
                    `INSERT test::${tableName} [{ id: ${i}, value: ${i * 10} }]`,
                    null,
                    []
                )
            );

            await Promise.all(promises);

            await tracker.waitForRows(10);

            // Rapid inserts may arrive in one or more batches depending on server poll timing
            expect(tracker.getCallCount()).toBeGreaterThanOrEqual(1);
            expect(tracker.getAllRows().length).toBe(10);

            // Verify all rows have correct values
            const rows = tracker.getAllRows();
            for (let i = 0; i < 10; i++) {
                const row = rows.find(r => r.id === i);
                expect(row).toBeDefined();
                expect(row?.value).toBe(i * 10);
            }

            await wsClient.ephemeralUnsubscribe([ephemeralSubscriptionId]);
        }, 15000);
    });
});
