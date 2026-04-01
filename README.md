# Infilect Data Ingestion Assignment (Node.js)

This project implements the assignment in Node.js instead of Python.

## Stack

- Node.js + Express
- PostgreSQL via `pg`
- `multer` for uploads
- `csv-parser` for streaming CSV ingestion

## Endpoints

- `GET /health`
- `POST /api/upload/stores`
- `POST /api/upload/users`
- `POST /api/upload/mappings`

Each upload endpoint expects `multipart/form-data` with a single file field named `file`.

## Run

```bash
npm install
npm start
```

Set your Postgres connection first:

```bash
$env:DATABASE_URL="postgresql://postgres:postgres@localhost:5432/infilect_assignment"
```

## Docker

Run the full stack with Docker:

```bash
docker compose up --build
```

This starts:

- Node.js API on `http://localhost:3000`
- PostgreSQL on `localhost:5432`

Default Docker database settings:

```text
database: infilect_assignment
user: postgres
password: raju
```

Stop containers with:

```bash
docker compose down
```

Server default:

```bash
http://localhost:3000
```

## Sample curl commands

```bash
curl -X POST http://localhost:3000/api/upload/stores -F "file=@data/stores_master.csv"
curl -X POST http://localhost:3000/api/upload/users -F "file=@data/users_master.csv"
curl -X POST http://localhost:3000/api/upload/mappings -F "file=@data/store_user_mapping.csv"
```

## Sample response

Example response for `POST /api/upload/stores`:

```json
{
  "fileType": "stores",
  "totalRows": 100,
  "succeededRows": 92,
  "failedRows": 8,
  "processingTimeMs": 40,
  "failurePolicy": "Skipped invalid rows and ingested valid rows.",
  "errorReportPath": "C:\\Users\\br102\\OneDrive\\Desktop\\New folder (3)\\reports\\stores-errors-2026-04-01T14-28-20-399Z.json",
  "errorsPreview": [
    {
      "rowNumber": 7,
      "column": "store_id",
      "reason": "Duplicate store_id found."
    }
  ]
}
```

## Performance helper

To ingest the provided sample files in order from the local `data/` folder:

```bash
npm run ingest:samples
```

To run the 500k store ingestion performance script on a clean database:

```bash
npm run ingest:500k
```

To start the server and automatically ingest the CSV files from `data/`:

```bash
npm run demo
```

## Notes

- Failure policy: invalid rows are skipped, valid rows are ingested.
- Lookup tables are populated dynamically using normalized get-or-create logic.
- CSV headers are validated before processing, and files with missing or incorrect headers are rejected early.
- Default database is PostgreSQL, not SQLite.
- Error reports are written to the `reports/` folder and summarized in the API response.
- Ingestion responses now include stage timing data and row stats such as inserted, updated, and failed counts.
- The service also writes structured JSON logs for completed ingestion runs.
# retail-master-data-ingestion
A Node.js and PostgreSQL backend service for CSV-based master data ingestion, validation, lookup normalization, and scalable bulk processing of retail store, user, and mapping records.
