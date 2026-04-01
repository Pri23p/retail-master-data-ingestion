# Performance Evidence

Run date: April 2, 2026

Command used:

```bash
npm run ingest:500k
```

Observed result on this local machine:

- File: `data/stores_master_500k.csv`
- Total rows: 500000
- Succeeded rows: 491449
- Failed rows: 8551
- Total processing time: 167158 ms
- Processing model: synchronous API-style ingestion flow
- Strategy: bulk-oriented PostgreSQL ingestion with staged processing, validation, normalization, and upsert handling for store master data

Implementation note:

- The code uses asynchronous Node.js I/O internally (`async/await`, streams, and non-blocking database calls), but the ingestion flow is synchronous from the API perspective because validation and database writes complete before the request/command finishes.
- This implementation does not use a background queue or worker system, so it should not be described as asynchronous job processing.
- For large files, the pipeline avoids one giant in-memory operation and instead processes the data in smaller steps through staged/bulk database operations.

Generated error report:

- `reports/stores-errors-2026-04-02T...json`
