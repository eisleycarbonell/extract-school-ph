import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { loadEnvFile } from 'node:process';
import express from 'express';
import cors from 'cors';
import pg from 'pg';
import { Server } from 'socket.io';
import { enrollmentTable } from './import-enrollment.ts';
import { importOptions, importSchools, type Progress } from './import-schools.ts';

const localHosts = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);
const schoolColumns = 'source_row, school_id, school_name, head_position, address, school_type';

async function locationJoin(db: pg.Pool) {
    const { rows: [row] } = await db.query('SELECT to_regclass($1) AS enrollment', [enrollmentTable]);
    const location = row.enrollment
        ? `SELECT NULLIF(btrim(e.region), '') AS region, NULLIF(btrim(e.province), '') AS province,
                  NULLIF(btrim(e.municipality), '') AS city, NULLIF(btrim(e.barangay), '') AS barangay
           FROM ${enrollmentTable} AS e
           WHERE e.school_id = school.school_id
           ORDER BY e.sy DESC LIMIT 1`
        : 'SELECT NULL::text AS region, NULL::text AS province, NULL::text AS city, NULL::text AS barangay';
    return `LEFT JOIN LATERAL (${location}) AS location ON true`;
}

function localRequest(host?: string, origin?: string) {
    try {
        return !!host && localHosts.has(new URL(`http://${host}`).hostname) &&
            (!origin || localHosts.has(new URL(origin).hostname));
    } catch {
        return false;
    }
}

interface Job extends Progress {
    id: string;
    status: 'running' | 'completed' | 'failed';
    error?: string;
}

export function createApi(key = process.env.IMPORT_API_KEY, run = importSchools) {
    const app = express();
    const server = createServer(app);
    const io = new Server(server, { cors: { origin: true } });
    const databaseUrl = process.env.DATABASE_URL;
    const schoolsDb = databaseUrl ? new pg.Pool({ connectionString: databaseUrl, connectionTimeoutMillis: 5000 }) : undefined;
    schoolsDb?.on('error', error => console.error('School database connection failed:', error.message));
    server.once('close', () => { void schoolsDb?.end(); });
    let job: Job | null = null;
    const snapshot = () => job ?? { status: 'idle' };
    const broadcast = () => io.emit('import:progress', snapshot());

    app.get('/', (_req, res) => { res.send('Hello World!'); });
    app.use('/api', cors(), (req, res, next) => {
        const allowed = key ? req.get('authorization') === `Bearer ${key}` : localRequest(req.get('host'), req.get('origin'));
        if (!allowed) { res.status(401).json({ error: 'Unauthorized' }); return; }
        next();
    });
    io.use((socket, next) => {
        const { host, origin } = socket.handshake.headers;
        const allowed = key ? socket.handshake.auth.token === key : localRequest(host, origin);
        next(allowed ? undefined : new Error('Unauthorized'));
    });
    io.on('connection', socket => { socket.emit('import:progress', snapshot()); });
    app.get('/api/import', (_req, res) => { res.set('Cache-Control', 'no-store').json(snapshot()); });
    app.get('/api/schools', async (req, res) => {
        const { page: requestedPage = '1', limit: requestedLimit = '100' } = req.query;
        const page = Number(requestedPage);
        const limit = Number(requestedLimit);
        const offset = (page - 1) * limit;
        if (typeof requestedPage !== 'string' || !/^\d+$/.test(requestedPage) ||
            typeof requestedLimit !== 'string' || !/^\d+$/.test(requestedLimit) ||
            page < 1 || limit < 1 || limit > 500 || !Number.isSafeInteger(page) || !Number.isSafeInteger(offset)) {
            res.status(400).json({ error: 'page must be a positive integer and limit must be between 1 and 500' });
            return;
        }
        res.set('Cache-Control', 'no-store');
        if (!schoolsDb) {
            res.status(503).json({ error: 'School database is unavailable' });
            return;
        }
        try {
            const join = await locationJoin(schoolsDb);
            const { rows: [result] } = await schoolsDb.query(`
                SELECT (SELECT count(*) FROM public.deped_schools)::integer AS total,
                       COALESCE(json_agg(s ORDER BY s.source_row), '[]'::json) AS schools
                FROM (
                    SELECT school.*, location.*
                    FROM (
                        SELECT ${schoolColumns} FROM public.deped_schools
                        ORDER BY source_row LIMIT $1 OFFSET $2
                    ) AS school
                    ${join}
                ) AS s
            `, [limit, offset]);
            res.json({ page, limit, total: result.total, totalPages: Math.ceil(result.total / limit), schools: result.schools });
        } catch (error) {
            if ((error as { code?: string }).code === '42P01') {
                res.json({ page, limit, total: 0, totalPages: 0, schools: [] });
                return;
            }
            console.error('School list query failed:', (error as Error).message);
            res.status(503).json({ error: 'School database is unavailable' });
        }
    });
    app.get('/api/schools/:schoolId', async (req, res) => {
        res.set('Cache-Control', 'no-store');
        if (!schoolsDb) {
            res.status(503).json({ error: 'School database is unavailable' });
            return;
        }
        try {
            const join = await locationJoin(schoolsDb);
            const { rows: [school] } = await schoolsDb.query(`
                SELECT school.*, location.*
                FROM (
                    SELECT ${schoolColumns} FROM public.deped_schools
                    WHERE school_id = $1 ORDER BY source_row LIMIT 1
                ) AS school
                ${join}
            `, [req.params.schoolId]);
            if (!school) {
                res.status(404).json({ error: 'School not found' });
                return;
            }
            res.json(school);
        } catch (error) {
            if ((error as { code?: string }).code === '42P01') {
                res.status(404).json({ error: 'School not found' });
                return;
            }
            console.error('School lookup failed:', (error as Error).message);
            res.status(503).json({ error: 'School database is unavailable' });
        }
    });
    app.post('/api/import', express.json({ limit: '4kb' }), (req, res) => {
        if (job?.status === 'running') { res.status(409).json(job); return; }
        if (req.body === undefined && req.headers['content-type'] && !req.is('application/json')) {
            res.status(415).json({ error: 'Use application/json' }); return;
        }
        let options;
        try {
            options = importOptions(req.body === undefined ? {} : req.body);
        } catch (error) {
            res.status(400).json({ error: (error as Error).message }); return;
        }
        const current: Job = { id: randomUUID(), status: 'running', phase: 'fetching', currentPage: options.startPage,
            rowsSaved: 0, totalRows: 0, pagesSaved: 0, totalPages: 0 };
        job = current;
        res.location('/api/import').status(202).json(current);
        broadcast();
        void run(options, progress => {
            Object.assign(current, progress);
            broadcast();
        }).then(() => {
            current.status = 'completed';
        }).catch((error: Error) => {
            current.status = 'failed';
            // Only source report errors are suitable for external clients.
            current.error = /^(Page \d+:|Start page exceeds)/.test(error.message)
                ? error.message : 'Import failed. See the server log.';
            console.error('School import failed:', error.message);
        }).finally(broadcast);
    });
    return { server, io };
}

if (import.meta.main) {
    loadEnvFile();
    const host = process.env.HOST || '127.0.0.1';
    const port = Number(process.env.PORT || 3000);
    if (!localHosts.has(host) && !process.env.IMPORT_API_KEY) throw new Error('Set IMPORT_API_KEY for external access');
    const { server } = createApi();
    server.listen(port, host, () => console.log(`School import API listening on ${host}:${port}`));
}
