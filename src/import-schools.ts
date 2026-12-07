import { loadEnvFile } from 'node:process';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as wait } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { load } from 'cheerio';
import pg from 'pg';

const endpoint = 'https://ebeis.deped.gov.ph/beis/reports_info/viewMasterList';
const headers = ['School ID', 'School Name', 'Head / Position', 'Address', 'School Type'];
const columns = 'source_row, school_id, school_name, head_position, address, school_type';

export interface ImportOptions { startPage: number; delaySeconds: number }
export interface Progress {
    currentPage: number;
    pagesSaved: number;
    totalPages: number;
    rowsSaved: number;
    totalRows: number;
    phase: 'fetching' | 'publishing';
}

export function importOptions(input: unknown): ImportOptions {
    if (input === null || typeof input !== 'object' || Array.isArray(input)) throw new Error('Expected a JSON object');
    if (Object.keys(input).some(k => !['startPage', 'delaySeconds'].includes(k))) throw new Error('Unknown import option');
    const { startPage = 1, delaySeconds = 2 } = input as Partial<ImportOptions>;
    if (!Number.isSafeInteger(startPage) || startPage < 1) throw new Error('startPage must be a positive integer');
    if (!Number.isFinite(delaySeconds) || delaySeconds <= 0 || delaySeconds > 86400) {
        throw new Error('delaySeconds must be greater than zero and at most 86400');
    }
    return { startPage, delaySeconds };
}

export function parsePage(html: string, page: number) {
    const $ = load(html);
    const table = $('table.reporttable');
    const bounds = /([\d,]+) results found\.\s*Displaying results ([\d,]+) to\s+([\d,]+)/i.exec($('body').text());
    const heading = table.find('tr').first().find('th').map((_, h) => $(h).text().trim()).get();
    if (!bounds || table.length !== 1 || JSON.stringify(heading) !== JSON.stringify(headers)) {
        throw new Error(`Page ${page}: unexpected report layout`);
    }
    table.find('br').replaceWith(' ');
    const rows = table.find('tr').slice(1).toArray().map(tr =>
        $(tr).children('td').map((_, td) => $(td).text().replace(/\s+/g, ' ').trim()).get());
    const [total, start, end] = bounds.slice(1).map(n => Number(n.replaceAll(',', '')));
    if (!rows.length || rows.length !== end - start + 1 || rows.some(row => row.length !== headers.length)) {
        throw new Error(`Page ${page}: incomplete report`);
    }
    return { total, start, end, rows };
}

async function fetchPage(page: number, delaySeconds: number) {
    for (let attempt = 0; ; attempt++) {
        await wait(delaySeconds * 1000);
        const form = new FormData();
        form.set('page', String(page));
        let html: string;
        let backoff = 1000 * 2 ** attempt;
        try {
            const response = await fetch(endpoint, {
                method: 'POST', body: form, signal: AbortSignal.timeout(40000), redirect: 'manual',
            });
            if (!response.ok) {
                await response.body?.cancel();
                if (response.status !== 429 && response.status < 500) {
                    throw new SourceDenied(`Page ${page}: HTTP ${response.status}`);
                }
                const retry = response.headers.get('retry-after');
                if (retry) {
                    const ms = /^\d+$/.test(retry) ? Number(retry) * 1000 : Date.parse(retry) - Date.now();
                    if (Number.isFinite(ms)) backoff = Math.max(backoff, ms);
                }
                throw new Error(`HTTP ${response.status}`);
            }
            html = await response.text();
        } catch (error) {
            if (error instanceof SourceDenied) throw error;
            if (attempt >= 5 || backoff > 2_147_483_647) throw new Error(`Page ${page}: ${(error as Error).message}`);
            await wait(backoff);
            continue;
        }
        return parsePage(html, page);
    }
}
class SourceDenied extends Error {}

async function publish(cache: DatabaseSync, size: number, expected: number, partial: boolean) {
    const table = partial ? 'deped_schools_partial' : 'deped_schools';
    if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required');
    const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
    await client.connect();
    try {
        await client.query('BEGIN');
        await client.query(`CREATE TEMP TABLE incoming (
            source_row integer PRIMARY KEY, school_id text NOT NULL, school_name text NOT NULL,
            head_position text NOT NULL, address text NOT NULL, school_type text NOT NULL) ON COMMIT DROP`);
        let batch: string[][] = [];
        let count = 0;
        async function flush() {
            if (!batch.length) return;
            const result = await client.query(`INSERT INTO incoming (${columns})
                SELECT (r->>0)::integer, r->>1, r->>2, r->>3, r->>4, r->>5
                FROM jsonb_array_elements($1::jsonb) AS r`, [JSON.stringify(batch)]);
            count += result.rowCount ?? 0;
            batch = [];
        }
        for (const record of cache.prepare('SELECT number, payload FROM page ORDER BY number').iterate()) {
            const rows: string[][] = JSON.parse(String(record.payload));
            rows.forEach((row, i) => batch.push([String((Number(record.number) - 1) * size + i + 1), ...row]));
            if (batch.length >= 1000) await flush();
        }
        await flush();
        if (count !== expected) throw new Error(`Staged ${count} rows, expected ${expected}`);
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`public.${table}`]);
        await client.query(`CREATE TABLE IF NOT EXISTS public.${table} (LIKE incoming INCLUDING ALL)`);
        await client.query(`LOCK TABLE public.${table} IN EXCLUSIVE MODE`);
        await client.query(`DELETE FROM public.${table}`);
        const result = await client.query(`INSERT INTO public.${table} (${columns}) SELECT ${columns} FROM incoming`);
        if (result.rowCount !== expected) throw new Error('Published count mismatch');
        await client.query(`CREATE INDEX IF NOT EXISTS ${table}_school_id_idx ON public.${table} (school_id)`);
        await client.query('COMMIT');
    } catch (error) {
        await client.query('ROLLBACK');
        throw error;
    } finally {
        await client.end();
    }
}

export async function importSchools(options: ImportOptions, report: (progress: Progress) => void) {
    const cache = new DatabaseSync('.deped-import.sqlite3');
    try {
        cache.exec(`PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;
            CREATE TABLE IF NOT EXISTS page (number INTEGER PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS snapshot (total INTEGER, size INTEGER); COMMIT;`);
        const saved = cache.prepare('SELECT COUNT(*) AS pages, COALESCE(SUM(json_array_length(payload)), 0) AS rows FROM page');
        const meta = cache.prepare('SELECT total, size FROM snapshot').get();
        const counts = saved.get()!;
        const progress: Progress = {
            currentPage: options.startPage, phase: 'fetching',
            pagesSaved: Number(counts.pages), rowsSaved: Number(counts.rows),
            totalRows: Number(meta?.total ?? 0), totalPages: meta ? Math.ceil(Number(meta.total) / Number(meta.size)) : 0,
        };
        const read = (page: number) => {
            progress.currentPage = page;
            report({ ...progress });
            return fetchPage(page, options.delaySeconds);
        };
        let size = Number(meta?.size ?? 0);
        try {
            const requested = await read(options.startPage);
            const first = options.startPage === 1 ? requested : await read(1);
            const total = first.total;
            size = first.rows.length;
            const last = Math.ceil(total / size);
            const check = (page: number, data: typeof first) => {
                if (data.total !== total || data.start !== (page - 1) * size + 1 || data.end !== Math.min(page * size, total)) {
                    throw new Error(`Page ${page}: inconsistent source range`);
                }
            };
            if (options.startPage > last) throw new Error(`Start page exceeds last page ${last}`);
            check(1, first);
            check(options.startPage, requested);
            const previous = cache.prepare('SELECT payload FROM page WHERE number=1').get();
            const put = cache.prepare('INSERT OR REPLACE INTO page(number,payload) VALUES (?,?)');
            cache.exec('BEGIN');
            try {
                if (meta?.total !== total || meta.size !== size || !previous ||
                    JSON.stringify(JSON.parse(String(previous.payload))) !== JSON.stringify(first.rows)) {
                    cache.exec('DELETE FROM page; DELETE FROM snapshot');
                    cache.prepare('INSERT INTO snapshot(total,size) VALUES (?,?)').run(total, size);
                }
                put.run(1, JSON.stringify(first.rows));
                put.run(options.startPage, JSON.stringify(requested.rows));
                cache.exec('COMMIT');
            } catch (error) {
                cache.exec('ROLLBACK');
                throw error;
            }
            const seen = new Set(cache.prepare('SELECT number FROM page').all().map(row => Number(row.number)));
            Object.assign(progress, { currentPage: options.startPage, totalRows: total, totalPages: last,
                pagesSaved: seen.size, rowsSaved: Number(saved.get()!.rows) });
            report({ ...progress });
            for (let offset = 1; offset < last; offset++) {
                const page = (options.startPage - 1 + offset) % last + 1;
                if (seen.has(page)) continue;
                const data = await read(page);
                check(page, data);
                put.run(page, JSON.stringify(data.rows));
                progress.pagesSaved++;
                progress.rowsSaved += data.rows.length;
                report({ ...progress });
            }
            if (progress.pagesSaved !== last || progress.rowsSaved !== total) throw new Error('Incomplete checkpoint');
        } catch (error) {
            const persisted = cache.prepare('SELECT total, size FROM snapshot').get();
            const rows = Number(saved.get()!.rows);
            if (persisted && rows > 0 && rows < Number(persisted.total)) {
                await publish(cache, Number(persisted.size), rows, true);
            }
            throw error;
        }
        report({ ...progress, phase: 'publishing' });
        await publish(cache, size, progress.totalRows, false);
        cache.exec('BEGIN; DELETE FROM page; DELETE FROM snapshot; COMMIT');
    } finally {
        cache.close();
    }
}

if (import.meta.main) {
    loadEnvFile();
    const { values } = parseArgs({ options: { 'start-page': { type: 'string' }, delay: { type: 'string' } } });
    const options = importOptions({ startPage: Number(values['start-page'] ?? 1), delaySeconds: Number(values.delay ?? 2) });
    await importSchools(options, p => console.log(`${p.phase}: page ${p.currentPage}, ${p.rowsSaved}/${p.totalRows} rows`));
}
