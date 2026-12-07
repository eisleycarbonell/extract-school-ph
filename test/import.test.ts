import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import pg from 'pg';
import { io as connect } from 'socket.io-client';
import { createApi } from '../src/app.ts';
import { importSchools, parsePage } from '../src/import-schools.ts';

function fixture(page: number) {
    const start = (page - 1) * 2 + 1;
    const end = Math.min(start + 1, 7);
    const rows = Array.from({ length: end - start + 1 }, (_, i) =>
        `<tr><td>0${start+i}</td><td>A &amp; B<br>School</td><td></td><td>-</td><td>Kinder</td></tr>`);
    return `7 results found.<br>Displaying results ${start} to ${end}.
        <table class="reporttable"><tr><th>School ID</th><th>School Name</th><th>Head / Position</th>
        <th>Address</th><th>School Type</th></tr>${rows.join('')}</table>`;
}

test('parses all five source fields and rejects truncated reports', () => {
    assert.deepEqual(parsePage(fixture(4), 4).rows, [['07', 'A & B School', '', '-', 'Kinder']]);
    assert.throws(() => parsePage(fixture(4).replace('7 to 7', '7 to 8'), 4), /incomplete/);
});

test('external API authenticates, rejects overlaps, and sends current and terminal progress', { timeout: 10000 }, async t => {
    const gate = Promise.withResolvers<void>();
    const { server, io } = createApi('test-token', async (options, report) => {
        assert.deepEqual(options, { startPage: 2, delaySeconds: 2 });
        report({ currentPage: 2, pagesSaved: 1, totalPages: 2, rowsSaved: 30, totalRows: 31, phase: 'fetching' });
        await gate.promise;
        report({ currentPage: 1, pagesSaved: 2, totalPages: 2, rowsSaved: 31, totalRows: 31, phase: 'publishing' });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    t.after(async () => { gate.resolve(); await io.close(); });
    const headers = { authorization: 'Bearer test-token', 'content-type': 'application/json' };
    const post = (body: object) => fetch(base + '/api/import', { method: 'POST', headers, body: JSON.stringify(body) });
    assert.equal((await fetch(base + '/api/import')).status, 401);
    assert.equal((await post({ delaySeconds: 0 })).status, 400);
    const first = await post({ startPage: 2 });
    assert.equal(first.status, 202);
    const job = await first.json();
    assert.equal((await post({})).status, 409);
    const denied = connect(base, { auth: { token: 'wrong' }, autoConnect: false, reconnection: false });
    t.after(() => { denied.close(); });
    const rejectConnection = new Promise<Error>(resolve => denied.once('connect_error', resolve));
    denied.connect();
    assert.equal((await rejectConnection).message, 'Unauthorized');
    const socket = connect(base, { auth: { token: 'test-token' }, autoConnect: false });
    t.after(() => { socket.close(); });
    const current = new Promise<{ id: string; rowsSaved: number }>(resolve => socket.once('import:progress', resolve));
    socket.connect();
    const state = await current;
    assert.equal(state.id, job.id);
    assert.equal(state.rowsSaved, 30);
    const finished = new Promise<void>(resolve => socket.on('import:progress', p => {
        if (p.status === 'completed') resolve();
    }));
    gate.resolve();
    await finished;
    const final = await (await fetch(base + '/api/import', { headers })).json();
    assert.equal(final.status, 'completed');
    assert.equal(final.rowsSaved, 31);
});

test('checkpoints a forbidden response, resumes, backfills, and publishes to PostgreSQL', {
    skip: !process.env.TEST_POSTGRES_ADMIN_URL,
}, async t => {
    const url = new URL(process.env.TEST_POSTGRES_ADMIN_URL!);
    const admin = new pg.Client({ connectionString: url.href });
    const name = 'school_import_test_' + randomUUID().replaceAll('-', '');
    await admin.connect();
    t.after(() => admin.end());
    await admin.query(`CREATE DATABASE ${name}`);
    url.pathname = '/' + name;
    const previousUrl = process.env.DATABASE_URL;
    const previousDir = process.cwd();
    const dir = await mkdtemp(join(tmpdir(), 'school-import-'));
    const client = new pg.Client({ connectionString: url.href });
    try {
        await client.connect();
        process.env.DATABASE_URL = url.href;
        process.chdir(dir);
        const calls: number[] = [];
        let blocked = true;
        t.mock.method(globalThis, 'fetch', async (_url: string, init: RequestInit) => {
            assert.equal(init.method, 'POST');
            const page = Number((init.body as FormData).get('page'));
            calls.push(page);
            return page === 4 && blocked ? new Response(null, { status: 403 }) : new Response(fixture(page));
        });
        await assert.rejects(importSchools({ startPage: 3, delaySeconds: 0.001 }, () => {}), /Page 4: HTTP 403/);
        assert.deepEqual(calls, [3, 1, 4]);
        assert.deepEqual((await client.query('SELECT source_row FROM public.deped_schools_partial ORDER BY 1')).rows
            .map(r => r.source_row), [1, 2, 5, 6]);
        blocked = false;
        calls.length = 0;
        await importSchools({ startPage: 4, delaySeconds: 0.001 }, () => {});
        assert.deepEqual(calls, [4, 1, 2]);
        const all = await client.query('SELECT school_id FROM public.deped_schools ORDER BY source_row');
        assert.deepEqual(all.rows.map(r => r.school_id), ['01', '02', '03', '04', '05', '06', '07']);
    } finally {
        process.chdir(previousDir);
        if (previousUrl === undefined) delete process.env.DATABASE_URL;
        else process.env.DATABASE_URL = previousUrl;
        await client.end();
        await admin.query(`DROP DATABASE ${name}`);
        await rm(dir, { recursive: true, force: true });
    }
});
