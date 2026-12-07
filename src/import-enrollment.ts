import { createReadStream } from 'node:fs';
import { loadEnvFile } from 'node:process';
import { pipeline } from 'node:stream/promises';
import pg from 'pg';
import { from as copyFrom } from 'pg-copy-streams';

export const enrollmentTable = 'public.deped_enrollment_panel_2025_26';
const sourceFile = new URL('../src/file/enrollment_panel_2025-26.csv', import.meta.url);
const schema = `
    school_id text NOT NULL CHECK (school_id <> ''),
    school_name text,
    region text,
    region_const text,
    division text,
    province text,
    school_district text,
    legislative_district text,
    municipality text,
    barangay text,
    sector text,
    school_management text,
    annex_status text,
    offers_es boolean,
    offers_jhs boolean,
    offers_shs boolean,
    sy integer NOT NULL,
    sy_label text,
    enrol_total integer,
    enrol_es integer,
    enrol_jhs integer,
    enrol_shs integer,
    enrol_k integer,
    enrol_g1 integer,
    enrol_g2 integer,
    enrol_g3 integer,
    enrol_g4 integer,
    enrol_g5 integer,
    enrol_g6 integer,
    enrol_g7 integer,
    enrol_g8 integer,
    enrol_g9 integer,
    enrol_g10 integer,
    enrol_g11 integer,
    enrol_g12 integer,
    enrol_esng integer,
    enrol_jhsng integer,
    enrol_male integer,
    enrol_female integer,
    enrol_es_male integer,
    enrol_es_female integer,
    enrol_jhs_male integer,
    enrol_jhs_female integer,
    enrol_shs_male integer,
    enrol_shs_female integer,
    shs_abm integer,
    shs_arts integer,
    shs_gas integer,
    shs_humss integer,
    shs_maritime integer,
    shs_sports integer,
    shs_stem integer,
    shs_tvl integer,
    shs_unique integer,
    shs_sshs_acad integer,
    shs_sshs_techpro integer,
    enrol_missing boolean,
    coc_2025 text,
    present boolean,
    first_sy integer,
    last_sy integer,
    n_gap_years integer,
    present_prev_year boolean,
    present_next_year boolean,
    is_entry boolean,
    is_exit boolean,
    enrol_total_prev numeric,
    sy_prev numeric,
    yoy_growth numeric,
    PRIMARY KEY (school_id, sy)
`;

if (import.meta.main) {
    loadEnvFile();
    const { DATABASE_URL } = process.env;
    if (!DATABASE_URL) throw new Error('DATABASE_URL is required');
    const client = new pg.Client({ connectionString: DATABASE_URL });
    await client.connect();
    try {
        await client.query('BEGIN');
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [enrollmentTable]);
        await client.query(`CREATE TABLE IF NOT EXISTS ${enrollmentTable} (${schema})`);
        await client.query(`CREATE TEMP TABLE enrollment_import (LIKE ${enrollmentTable} INCLUDING ALL) ON COMMIT DROP`);
        const stream = client.query(copyFrom('COPY enrollment_import FROM STDIN WITH (FORMAT csv, HEADER MATCH)'));
        await pipeline(createReadStream(sourceFile), stream);
        if (!stream.rowCount) throw new Error('The CSV has no enrollment rows');
        await client.query(`LOCK TABLE ${enrollmentTable} IN EXCLUSIVE MODE`);
        await client.query(`DELETE FROM ${enrollmentTable}`);
        const { rowCount } = await client.query(`INSERT INTO ${enrollmentTable} SELECT * FROM enrollment_import`);
        if (rowCount !== stream.rowCount) throw new Error('Enrollment import count mismatch');
        await client.query('COMMIT');
        console.log(`Imported ${rowCount} rows into ${enrollmentTable}`);
    } catch (error) {
        await client.query('ROLLBACK');
        throw error;
    } finally {
        await client.end();
    }
}
