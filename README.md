# School import API

The importer reads the DepEd EBEIS School Master List and writes completed imports to the PostgreSQL table `public.deped_schools`. The API lists schools from that table and reports the progress of refresh jobs.

## Start the API

From the project directory, run the following with Node.js 24.2 or later.

```powershell
npm ci
npm start
```

The server and command-line importer read `DATABASE_URL` from the project's `.env` file. The server prints its listening address at startup. The examples below use port 3002, which is configured in this workspace. If you change `PORT` in `.env`, use that port in your requests. If startup reports `EADDRINUSE`, check for an existing server on that port or set `PORT` to an available port.

To compile the TypeScript source to JavaScript in `dist/` and run the compiled API from the project directory, use:

```powershell
npm run build
npm run start:build
```

## Use the API locally

| Interface | Behavior |
| --- | --- |
| `POST /api/import` | Starts a refresh and returns HTTP 202 with a job ID. The optional JSON body accepts `startPage` (default 1) and `delaySeconds` (default 2). A second start during a run returns HTTP 409 with the active job. |
| `GET /api/import` | Returns the latest job snapshot, or `{"status":"idle"}` before the first run in this server process. |
| `GET /api/schools?page=1&limit=100` | Returns published PostgreSQL records in source order, with `schools`, `page`, `limit`, `total`, and `totalPages`. Defaults to page 1 and 100 records. The maximum is 500 records per page. Request pages 1 through `totalPages` to read the full list. |
| `GET /api/schools/:schoolId` | Returns one school by its exact DepEd ID, including its location. An unknown school ID returns HTTP 404. |
| Socket.IO event `import:progress` | Sends the current snapshot on connection and reconnection, then streams updates through completion or failure. |

### Read the existing school list

```powershell
$base = 'http://127.0.0.1:3002'
$result = Invoke-RestMethod "$base/api/schools?page=1&limit=500"
$result.schools
$result.total
$result.totalPages
Invoke-RestMethod "$base/api/schools/100000"
```

Use the same limit for each page. At the verified count of 83,218 schools, a limit of 500 gives 167 pages. Use the response's `totalPages` for future runs.

Each school in the list and detail responses includes `region`, `province`, `city`, and `barangay`. The API matches the CSV to the master list by `school_id`, preserves IDs as text, and takes `city` from the CSV's `municipality` column. A location field is `null` if its CSV value is blank or the school has no matching row.

### Start a refresh and check progress

```powershell
$base = 'http://127.0.0.1:3002'
Invoke-RestMethod -Method Post -Uri "$base/api/import" `
  -ContentType 'application/json' -Body '{"startPage":1,"delaySeconds":2}'

Invoke-RestMethod "$base/api/import"
```

HTTP 202 means the server accepted the job. Poll `GET /api/import` until `status` is `completed` or `failed`. While the job runs, the response gives `currentPage`, `pagesSaved`, `totalPages`, `rowsSaved`, `totalRows`, and `phase`. Before a job runs in the current server process, the status is `idle`. The published school list remains available across server restarts.

## Call from another application

To listen on another machine's network interface, set `HOST=0.0.0.0` and a private `IMPORT_API_KEY` in the server's `.env`, then restart. For HTTP, send `Authorization: Bearer <token>`. For Socket.IO, pass the token as `auth.token`. Use HTTPS when sending the token over an external network.

For live updates, install `socket.io-client` in the calling project. Set `SCHOOL_API_URL` to the server's reachable base URL and `IMPORT_API_KEY` to the same token configured on the server. This example starts a refresh and watches the job until it finishes.

```js
import { io } from 'socket.io-client';

const base = process.env.SCHOOL_API_URL;
const token = process.env.IMPORT_API_KEY;
const response = await fetch(new URL('/api/import', base), {
  method: 'POST',
  headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
  body: JSON.stringify({ startPage: 1, delaySeconds: 2 }),
});
const started = await response.json();
if (!response.ok && response.status !== 409) throw new Error(started.error);

const socket = io(base, { auth: { token }, autoConnect: false });
socket.on('import:progress', job => {
  if (job.id !== started.id) return;
  console.log(job.status, job.currentPage, job.pagesSaved, job.totalPages, job.rowsSaved);
  if (job.error) console.error(job.error);
  if (['completed', 'failed'].includes(job.status)) socket.close();
});
socket.on('connect_error', error => console.error(error.message));
socket.connect();
```

## PostgreSQL tables

| Table | Contents |
| --- | --- |
| `public.deped_schools` | The latest complete import. A successful refresh replaces its rows in one transaction. `GET /api/schools` reads this table. |
| `public.deped_schools_partial` | Verified rows the importer could save after an incomplete run. This table may contain an earlier partial import after a later complete refresh. |
| `public.deped_enrollment_panel_2025_26` | All columns from `src/file/enrollment_panel_2025-26.csv`. Rows are keyed by `school_id` and school year (`sy`). The API uses the latest available row for each school's location. |

The complete and partial master-list tables have the same columns.

| Column | Type | Meaning |
| --- | --- | --- |
| `source_row` | `integer` | One-based position in the DepEd report and the primary key. |
| `school_id` | `text` | DepEd school ID, stored as text to preserve leading zeroes. |
| `school_name` | `text` | School name. |
| `head_position` | `text` | The head and position in the original DepEd field. |
| `address` | `text` | School address. |
| `school_type` | `text` | School type as reported by DepEd. |

```sql
SELECT source_row, school_id, school_name, head_position, address, school_type
FROM public.deped_schools
ORDER BY source_row
LIMIT 10;
```

## Resume or run from the command line

To load or refresh the enrollment CSV in PostgreSQL, run:

```powershell
npm run import:enrollment
```

The command validates the CSV in a staging table and replaces the enrollment rows in one transaction. Run it after changing the source CSV.

The importer waits before each source request, respects `Retry-After`, and stops on HTTP 403. It saves verified pages in `.deped-import.sqlite3` in the working directory. Start another run to reuse matching checkpoints. The importer fetches the requested start page, checks page 1, and fills any earlier gaps before publishing the complete list.

```powershell
npm run import:schools -- --start-page 1512 --delay 2
```

The command-line importer prints progress in the terminal. Use `POST /api/import` to track a job through the status endpoint or Socket.IO.
