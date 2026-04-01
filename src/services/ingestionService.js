const fs = require("fs");
const readline = require("readline");
const csv = require("csv-parser");
const { pipeline } = require("stream/promises");
const { from: copyFrom } = require("pg-copy-streams");
const { pool } = require("../db");
const {
  canonicalizeLookup,
  createStageTimer,
  isValidDate,
  isValidEmail,
  isValidPhone,
  logEvent,
  normalizeText,
  parseBoolean,
  summarizeResult,
  toNullableString,
  writeErrorReport,
} = require("../utils");

const LOOKUP_TABLES = {
  store_brand: "store_brands",
  store_type: "store_types",
  city: "cities",
  state: "states",
  country: "countries",
  region: "regions",
};

const INSERT_BATCH_SIZE = 1000;
const MAX_LARGE_FILE_ERROR_DETAILS = 500;
const EXPECTED_HEADERS = {
  stores: [
    "store_id",
    "store_external_id",
    "name",
    "title",
    "store_brand",
    "store_type",
    "city",
    "state",
    "country",
    "region",
    "latitude",
    "longitude",
  ],
  users: [
    "username",
    "first_name",
    "last_name",
    "email",
    "user_type",
    "phone_number",
    "supervisor_username",
    "is_active",
  ],
  mappings: [
    "username",
    "store_id",
    "date",
    "is_active",
  ],
};

function makeError(rowNumber, column, reason, rawRow) {
  return { rowNumber, column, reason, rawRow };
}

async function validateCsvHeaders(filePath, expectedHeaders) {
  const stream = fs.createReadStream(filePath);
  const rl = readline.createInterface({
    input: stream,
    crlfDelay: Infinity,
  });

  try {
    for await (const line of rl) {
      const actualHeaders = line
        .split(",")
        .map((header) => header.trim().replace(/^\uFEFF/, ""));

      const matches =
        actualHeaders.length === expectedHeaders.length &&
        actualHeaders.every((header, index) => header === expectedHeaders[index]);

      if (!matches) {
        throw new Error(
          `Invalid CSV headers. Expected: ${expectedHeaders.join(", ")}. Received: ${actualHeaders.join(", ")}.`
        );
      }

      return;
    }

    throw new Error("CSV file is empty or missing a header row.");
  } finally {
    rl.close();
    stream.destroy();
  }
}

function collectCsvRows(filePath, onRow) {
  return new Promise((resolve, reject) => {
    let rowNumber = 1;
    fs.createReadStream(filePath)
      .pipe(csv())
      .on("data", (row) => {
        rowNumber += 1;
        onRow(row, rowNumber);
      })
      .on("end", resolve)
      .on("error", reject);
  });
}

async function loadExistingSet(client, tableName, keyField) {
  const { rows } = await client.query(`SELECT ${keyField} FROM ${tableName}`);
  return new Set(rows.map((row) => normalizeText(row[keyField]).toLowerCase()));
}

async function loadReferenceMap(client, tableName, keyField) {
  const { rows } = await client.query(`SELECT id, ${keyField} FROM ${tableName}`);
  const map = new Map();
  for (const row of rows) {
    map.set(normalizeText(row[keyField]).toLowerCase(), row.id);
  }
  return map;
}

async function executeBatchedInsert(
  client,
  tableName,
  columns,
  records,
  mapRecordToValues,
  options = {}
) {
  if (records.length === 0) {
    return;
  }

  const values = [];
  const placeholders = records.map((record, recordIndex) => {
    const rowValues = mapRecordToValues(record);
    const baseIndex = recordIndex * rowValues.length;
    values.push(...rowValues);
    return `(${rowValues.map((_, valueIndex) => `$${baseIndex + valueIndex + 1}`).join(", ")})`;
  });

  const conflictClause = options.conflictClause ? ` ${options.conflictClause}` : "";

  await client.query(
    `
      INSERT INTO ${tableName} (${columns.join(", ")})
      VALUES ${placeholders.join(", ")}${conflictClause}
    `,
    values
  );
}

async function createLookupResolver(client) {
  const caches = {};

  for (const [field, table] of Object.entries(LOOKUP_TABLES)) {
    caches[field] = new Map();
    const { rows } = await client.query(`SELECT id, name FROM ${table}`);
    for (const row of rows) {
      caches[field].set(canonicalizeLookup(row.name), row.id);
    }
  }

  return async function resolve(field, rawValue) {
    const normalized = normalizeText(rawValue);
    const key = canonicalizeLookup(rawValue);
    const table = LOOKUP_TABLES[field];

    if (caches[field].has(key)) {
      return caches[field].get(key);
    }

    const result = await client.query(
      `
        INSERT INTO ${table} (name)
        VALUES ($1)
        ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
      `,
      [normalized]
    );

    const id = result.rows[0].id;
    caches[field].set(key, id);
    return id;
  };
}

function validateStoreRow(row, rowNumber, seenStoreIds) {
  const errors = [];
  const storeId = normalizeText(row.store_id);
  const storeExternalId = toNullableString(row.store_external_id, 255);
  const name = normalizeText(row.name);
  const title = normalizeText(row.title);
  const latitude = Number(row.latitude);
  const longitude = Number(row.longitude);
  const requiredLookups = ["store_brand", "store_type", "city", "state", "country", "region"];

  if (!storeId) {
    errors.push(makeError(rowNumber, "store_id", "store_id is required.", row));
  } else if (storeId.length > 255) {
    errors.push(makeError(rowNumber, "store_id", "store_id exceeds 255 characters.", row));
  } else if (seenStoreIds.has(storeId.toLowerCase())) {
    errors.push(makeError(rowNumber, "store_id", "Duplicate store_id found.", row));
  }

  if (!name) {
    errors.push(makeError(rowNumber, "name", "name is required.", row));
  } else if (name.length > 255) {
    errors.push(makeError(rowNumber, "name", "name exceeds 255 characters.", row));
  }

  if (!title) {
    errors.push(makeError(rowNumber, "title", "title is required.", row));
  } else if (title.length > 255) {
    errors.push(makeError(rowNumber, "title", "title exceeds 255 characters.", row));
  }

  for (const field of requiredLookups) {
    const value = normalizeText(row[field]);
    if (!value) {
      errors.push(makeError(rowNumber, field, `${field} is required.`, row));
    } else if (value.length > 255) {
      errors.push(makeError(rowNumber, field, `${field} exceeds 255 characters.`, row));
    }
  }

  if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90) {
    errors.push(makeError(rowNumber, "latitude", "latitude must be a number between -90 and 90.", row));
  }

  if (!Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
    errors.push(makeError(rowNumber, "longitude", "longitude must be a number between -180 and 180.", row));
  }

  if (errors.length > 0) {
    return { errors };
  }

  return {
    record: {
      store_id: storeId,
      store_external_id: storeExternalId,
      name,
      title,
      store_brand: normalizeText(row.store_brand),
      store_type: normalizeText(row.store_type),
      city: normalizeText(row.city),
      state: normalizeText(row.state),
      country: normalizeText(row.country),
      region: normalizeText(row.region),
      latitude,
      longitude,
      is_active: true,
    },
  };
}

function validateUserRow(row, rowNumber, seenUsernames) {
  const errors = [];
  const username = normalizeText(row.username);
  const email = normalizeText(row.email);
  const userType = Number(row.user_type);
  const phoneNumber = normalizeText(row.phone_number);
  const supervisorUsername = normalizeText(row.supervisor_username);
  const isActive = parseBoolean(row.is_active);

  if (!username) {
    errors.push(makeError(rowNumber, "username", "username is required.", row));
  } else if (username.length > 150) {
    errors.push(makeError(rowNumber, "username", "username exceeds 150 characters.", row));
  } else if (seenUsernames.has(username.toLowerCase())) {
    errors.push(makeError(rowNumber, "username", "Duplicate username found.", row));
  }

  const firstName = toNullableString(row.first_name, 150);
  const lastName = toNullableString(row.last_name, 150);

  if (!email) {
    errors.push(makeError(rowNumber, "email", "email is required.", row));
  } else if (email.length > 254) {
    errors.push(makeError(rowNumber, "email", "email exceeds 254 characters.", row));
  } else if (!isValidEmail(email)) {
    errors.push(makeError(rowNumber, "email", "email format is invalid.", row));
  }

  if (!Number.isInteger(userType) || ![1, 2, 3, 7].includes(userType)) {
    errors.push(makeError(rowNumber, "user_type", "user_type must be one of 1, 2, 3, 7.", row));
  }

  if (phoneNumber && (phoneNumber.length > 32 || !isValidPhone(phoneNumber))) {
    errors.push(makeError(rowNumber, "phone_number", "phone_number format is invalid.", row));
  }

  if (supervisorUsername && supervisorUsername.length > 150) {
    errors.push(makeError(rowNumber, "supervisor_username", "supervisor_username exceeds 150 characters.", row));
  }

  if (isActive === null) {
    errors.push(makeError(rowNumber, "is_active", "is_active must be a boolean value.", row));
  }

  if (errors.length > 0) {
    return { errors };
  }

  return {
    record: {
      username,
      first_name: firstName,
      last_name: lastName,
      email,
      user_type: userType,
      phone_number: phoneNumber,
      supervisor_username: supervisorUsername,
      is_active: isActive,
    },
  };
}

function validateMappingRow(row, rowNumber, seenMappings, storeIdMap, userIdMap) {
  const errors = [];
  const username = normalizeText(row.username);
  const storeId = normalizeText(row.store_id);
  const date = normalizeText(row.date);
  const isActive = parseBoolean(row.is_active);

  if (!username) {
    errors.push(makeError(rowNumber, "username", "username is required.", row));
  }

  if (!storeId) {
    errors.push(makeError(rowNumber, "store_id", "store_id is required.", row));
  }

  if (date && !isValidDate(date)) {
    errors.push(makeError(rowNumber, "date", "date must be in YYYY-MM-DD format.", row));
  }

  if (isActive === null) {
    errors.push(makeError(rowNumber, "is_active", "is_active must be a boolean value.", row));
  }

  const userId = username ? userIdMap.get(username.toLowerCase()) : null;
  const resolvedStoreId = storeId ? storeIdMap.get(storeId.toLowerCase()) : null;

  if (username && !userId) {
    errors.push(makeError(rowNumber, "username", "username was not found in users.", row));
  }

  if (storeId && !resolvedStoreId) {
    errors.push(makeError(rowNumber, "store_id", "store_id was not found in stores.", row));
  }

  const mappingKey = `${userId ?? username.toLowerCase()}|${resolvedStoreId ?? storeId.toLowerCase()}|${date}`;
  if (seenMappings.has(mappingKey)) {
    errors.push(makeError(rowNumber, "store_id", "Duplicate mapping found for user, store, and date.", row));
  }

  if (errors.length > 0) {
    return { errors };
  }

  return {
    record: {
      user_id: userId,
      store_id: resolvedStoreId,
      date: date || null,
      is_active: isActive,
    },
  };
}

async function ingestStores(filePath) {
  const client = await pool.connect();
  const startedAt = Date.now();
  const stageTimer = createStageTimer();
  const totals = { totalRows: 0, succeededRows: 0, failedRows: 0 };
  let errors = [];
  let rowStats = { insertedRows: 0, updatedRows: 0, failedRows: 0 };

  try {
    await validateCsvHeaders(filePath, EXPECTED_HEADERS.stores);
    await client.query("BEGIN");
    await client.query(`
      CREATE TEMP TABLE staging_stores_raw (
        row_num BIGSERIAL PRIMARY KEY,
        store_id TEXT,
        store_external_id TEXT,
        name TEXT,
        title TEXT,
        store_brand TEXT,
        store_type TEXT,
        city TEXT,
        state TEXT,
        country TEXT,
        region TEXT,
        latitude TEXT,
        longitude TEXT
      ) ON COMMIT DROP
    `);

    const copyStream = client.query(
      copyFrom(`
        COPY staging_stores_raw (
          store_id, store_external_id, name, title, store_brand, store_type,
          city, state, country, region, latitude, longitude
        )
        FROM STDIN WITH (FORMAT csv, HEADER true)
      `)
    );

    await pipeline(fs.createReadStream(filePath), copyStream);
    stageTimer.mark("copyToStaging");

    await client.query(`
      CREATE TEMP TABLE normalized_stores AS
      SELECT
        row_num,
        btrim(coalesce(store_id, '')) AS store_id,
        lower(btrim(coalesce(store_id, ''))) AS store_id_key,
        left(regexp_replace(btrim(coalesce(store_external_id, '')), '\s+', ' ', 'g'), 255) AS store_external_id,
        regexp_replace(btrim(coalesce(name, '')), '\s+', ' ', 'g') AS name,
        regexp_replace(btrim(coalesce(title, '')), '\s+', ' ', 'g') AS title,
        regexp_replace(btrim(coalesce(store_brand, '')), '\s+', ' ', 'g') AS store_brand,
        lower(regexp_replace(btrim(coalesce(store_brand, '')), '\s+', ' ', 'g')) AS store_brand_key,
        regexp_replace(btrim(coalesce(store_type, '')), '\s+', ' ', 'g') AS store_type,
        lower(regexp_replace(btrim(coalesce(store_type, '')), '\s+', ' ', 'g')) AS store_type_key,
        regexp_replace(btrim(coalesce(city, '')), '\s+', ' ', 'g') AS city,
        lower(regexp_replace(btrim(coalesce(city, '')), '\s+', ' ', 'g')) AS city_key,
        regexp_replace(btrim(coalesce(state, '')), '\s+', ' ', 'g') AS state,
        lower(regexp_replace(btrim(coalesce(state, '')), '\s+', ' ', 'g')) AS state_key,
        regexp_replace(btrim(coalesce(country, '')), '\s+', ' ', 'g') AS country,
        lower(regexp_replace(btrim(coalesce(country, '')), '\s+', ' ', 'g')) AS country_key,
        regexp_replace(btrim(coalesce(region, '')), '\s+', ' ', 'g') AS region,
        lower(regexp_replace(btrim(coalesce(region, '')), '\s+', ' ', 'g')) AS region_key,
        btrim(coalesce(latitude, '')) AS latitude_text,
        btrim(coalesce(longitude, '')) AS longitude_text,
        CASE
          WHEN btrim(coalesce(latitude, '')) ~ '^[+-]?([0-9]+(\.[0-9]+)?|\.[0-9]+)$'
          THEN btrim(coalesce(latitude, ''))::double precision
          ELSE NULL
        END AS latitude_num,
        CASE
          WHEN btrim(coalesce(longitude, '')) ~ '^[+-]?([0-9]+(\.[0-9]+)?|\.[0-9]+)$'
          THEN btrim(coalesce(longitude, ''))::double precision
          ELSE NULL
        END AS longitude_num,
        row_to_json(staging_stores_raw.*) AS raw_row,
        row_number() OVER (
          PARTITION BY lower(btrim(coalesce(store_id, '')))
          ORDER BY row_num
        ) AS store_id_occurrence
      FROM staging_stores_raw
    `);
    stageTimer.mark("normalize");

    await client.query(`
      CREATE INDEX idx_normalized_stores_store_id_key ON normalized_stores (store_id_key);
      CREATE INDEX idx_normalized_stores_store_brand_key ON normalized_stores (store_brand_key);
      CREATE INDEX idx_normalized_stores_store_type_key ON normalized_stores (store_type_key);
      CREATE INDEX idx_normalized_stores_city_key ON normalized_stores (city_key);
      CREATE INDEX idx_normalized_stores_state_key ON normalized_stores (state_key);
      CREATE INDEX idx_normalized_stores_country_key ON normalized_stores (country_key);
      CREATE INDEX idx_normalized_stores_region_key ON normalized_stores (region_key);
    `);
    stageTimer.mark("tempIndexes");

    await client.query(`
      CREATE TEMP TABLE store_errors AS
      WITH errors AS (
        SELECT row_num, 'store_id'::text AS column_name, 'store_id is required.'::text AS reason, raw_row
        FROM normalized_stores
        WHERE store_id = ''

        UNION ALL

        SELECT row_num, 'store_id', 'store_id exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(store_id) > 255

        UNION ALL

        SELECT row_num, 'store_id', 'Duplicate store_id found.', raw_row
        FROM normalized_stores
        WHERE store_id <> '' AND store_id_occurrence > 1

        UNION ALL

        SELECT row_num, 'name', 'name is required.', raw_row
        FROM normalized_stores
        WHERE name = ''

        UNION ALL

        SELECT row_num, 'name', 'name exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(name) > 255

        UNION ALL

        SELECT row_num, 'title', 'title is required.', raw_row
        FROM normalized_stores
        WHERE title = ''

        UNION ALL

        SELECT row_num, 'title', 'title exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(title) > 255

        UNION ALL

        SELECT row_num, 'store_brand', 'store_brand is required.', raw_row
        FROM normalized_stores
        WHERE store_brand = ''

        UNION ALL

        SELECT row_num, 'store_brand', 'store_brand exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(store_brand) > 255

        UNION ALL

        SELECT row_num, 'store_type', 'store_type is required.', raw_row
        FROM normalized_stores
        WHERE store_type = ''

        UNION ALL

        SELECT row_num, 'store_type', 'store_type exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(store_type) > 255

        UNION ALL

        SELECT row_num, 'city', 'city is required.', raw_row
        FROM normalized_stores
        WHERE city = ''

        UNION ALL

        SELECT row_num, 'city', 'city exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(city) > 255

        UNION ALL

        SELECT row_num, 'state', 'state is required.', raw_row
        FROM normalized_stores
        WHERE state = ''

        UNION ALL

        SELECT row_num, 'state', 'state exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(state) > 255

        UNION ALL

        SELECT row_num, 'country', 'country is required.', raw_row
        FROM normalized_stores
        WHERE country = ''

        UNION ALL

        SELECT row_num, 'country', 'country exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(country) > 255

        UNION ALL

        SELECT row_num, 'region', 'region is required.', raw_row
        FROM normalized_stores
        WHERE region = ''

        UNION ALL

        SELECT row_num, 'region', 'region exceeds 255 characters.', raw_row
        FROM normalized_stores
        WHERE length(region) > 255

        UNION ALL

        SELECT row_num, 'latitude', 'latitude must be a number between -90 and 90.', raw_row
        FROM normalized_stores
        WHERE latitude_num IS NULL OR latitude_num < -90 OR latitude_num > 90

        UNION ALL

        SELECT row_num, 'longitude', 'longitude must be a number between -180 and 180.', raw_row
        FROM normalized_stores
        WHERE longitude_num IS NULL OR longitude_num < -180 OR longitude_num > 180
      )
      SELECT * FROM errors
    `);
    stageTimer.mark("validate");

    await client.query(`
      CREATE TEMP TABLE valid_stores AS
      SELECT n.*
      FROM normalized_stores n
      WHERE NOT EXISTS (
        SELECT 1
        FROM store_errors e
        WHERE e.row_num = n.row_num
      )
    `);

    await client.query(`
      CREATE TEMP TABLE existing_store_ids AS
      SELECT v.store_id
      FROM valid_stores v
      JOIN stores s ON s.store_id = v.store_id
    `);
    stageTimer.mark("prepareValidRows");

    for (const tableField of Object.keys(LOOKUP_TABLES)) {
      const tableName = LOOKUP_TABLES[tableField];
      await client.query(
        `
          INSERT INTO ${tableName} (name)
          SELECT candidate.name
          FROM (
            SELECT MIN(${tableField}) AS name
            FROM valid_stores
            GROUP BY ${tableField}_key
          ) AS candidate
          LEFT JOIN ${tableName} existing
            ON lower(existing.name) = lower(candidate.name)
          WHERE existing.id IS NULL
        `
      );
    }
    stageTimer.mark("resolveLookups");

    await client.query(`
      INSERT INTO stores (
        store_id, store_external_id, name, title, store_brand_id, store_type_id,
        city_id, state_id, country_id, region_id, latitude, longitude, is_active
      )
      SELECT
        v.store_id,
        v.store_external_id,
        v.name,
        v.title,
        sb.id,
        st.id,
        c.id,
        s.id,
        co.id,
        r.id,
        v.latitude_num,
        v.longitude_num,
        TRUE
      FROM valid_stores v
      JOIN store_brands sb ON lower(sb.name) = v.store_brand_key
      JOIN store_types st ON lower(st.name) = v.store_type_key
      JOIN cities c ON lower(c.name) = v.city_key
      JOIN states s ON lower(s.name) = v.state_key
      JOIN countries co ON lower(co.name) = v.country_key
      JOIN regions r ON lower(r.name) = v.region_key
      ON CONFLICT (store_id) DO UPDATE SET
        store_external_id = EXCLUDED.store_external_id,
        name = EXCLUDED.name,
        title = EXCLUDED.title,
        store_brand_id = EXCLUDED.store_brand_id,
        store_type_id = EXCLUDED.store_type_id,
        city_id = EXCLUDED.city_id,
        state_id = EXCLUDED.state_id,
        country_id = EXCLUDED.country_id,
        region_id = EXCLUDED.region_id,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        is_active = EXCLUDED.is_active,
        modified_on = CURRENT_TIMESTAMP
    `);
    stageTimer.mark("upsertStores");

    const totalRowsResult = await client.query("SELECT COUNT(*)::int AS count FROM staging_stores_raw");
    const succeededRowsResult = await client.query("SELECT COUNT(*)::int AS count FROM valid_stores");
    const errorRowsResult = await client.query(
      "SELECT COUNT(DISTINCT row_num)::int AS count FROM store_errors"
    );
    const totalRows = totalRowsResult.rows[0].count;
    const succeededRows = succeededRowsResult.rows[0].count;
    const failedRows = errorRowsResult.rows[0].count;
    const updatedRowsResult = await client.query(
      "SELECT COUNT(*)::int AS count FROM existing_store_ids"
    );
    const updatedRows = updatedRowsResult.rows[0].count;
    const insertedRows = succeededRows - updatedRows;
    const errorDetailLimit =
      totalRows > 10000 ? MAX_LARGE_FILE_ERROR_DETAILS : 2147483647;
    const errorsResult = await client.query(`
      SELECT
        row_num + 1 AS "rowNumber",
        column_name AS column,
        reason,
        raw_row AS "rawRow"
      FROM store_errors
      ORDER BY row_num, column_name
      LIMIT ${errorDetailLimit}
    `);

    totals.totalRows = totalRows;
    totals.succeededRows = succeededRows;
    totals.failedRows = failedRows;
    rowStats = { insertedRows, updatedRows, failedRows };
    errors = errorsResult.rows;
    stageTimer.mark("collectResults");

    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
  const reportPath = writeErrorReport("stores", errors);
  const result = summarizeResult("stores", startedAt, totals, errors, reportPath, {
    stageTimingsMs: stageTimer.snapshot(),
    rowStats,
  });
  logEvent("ingestion_completed", {
    fileType: "stores",
    totalRows: result.totalRows,
    succeededRows: result.succeededRows,
    failedRows: result.failedRows,
    rowStats: result.rowStats,
    processingTimeMs: result.processingTimeMs,
    stageTimingsMs: result.stageTimingsMs,
  });
  return result;
}

async function ingestUsers(filePath) {
  const client = await pool.connect();
  const startedAt = Date.now();
  const stageTimer = createStageTimer();
  const errors = [];
  const totals = { totalRows: 0, succeededRows: 0, failedRows: 0 };
  let rowStats = { insertedRows: 0, updatedRows: 0, failedRows: 0 };

  try {
    await validateCsvHeaders(filePath, EXPECTED_HEADERS.users);
    await client.query("BEGIN");
    const existingUsernames = await loadExistingSet(client, "users", "username");
    const fileUsernames = new Set();
    const candidateRecords = [];

    await collectCsvRows(filePath, (row, rowNumber) => {
      totals.totalRows += 1;
      const result = validateUserRow(row, rowNumber, fileUsernames);

      if (result.errors) {
        errors.push(...result.errors);
        return;
      }

      candidateRecords.push({ ...result.record, rowNumber, rawRow: row });
      fileUsernames.add(result.record.username.toLowerCase());
    });
    stageTimer.mark("parseAndValidate");

    const availableUsernames = new Set(existingUsernames);
    for (const record of candidateRecords) {
      availableUsernames.add(record.username.toLowerCase());
    }

    const validRecords = [];
    for (const record of candidateRecords) {
      if (
        record.supervisor_username &&
        !availableUsernames.has(record.supervisor_username.toLowerCase())
      ) {
        errors.push(
          makeError(
            record.rowNumber,
            "supervisor_username",
            "supervisor_username was not found in existing or uploaded users.",
            record.rawRow
          )
        );
        continue;
      }

      validRecords.push(record);
    }
    stageTimer.mark("resolveSupervisors");

    for (let index = 0; index < validRecords.length; index += INSERT_BATCH_SIZE) {
      await executeBatchedInsert(
        client,
        "users",
        [
          "username",
          "first_name",
          "last_name",
          "email",
          "user_type",
          "phone_number",
          "supervisor_id",
          "is_active",
        ],
        validRecords.slice(index, index + INSERT_BATCH_SIZE),
        (record) => [
          record.username,
          record.first_name,
          record.last_name,
          record.email,
          record.user_type,
          record.phone_number,
          null,
          record.is_active,
        ],
        {
          conflictClause: `
            ON CONFLICT (username) DO UPDATE SET
              first_name = EXCLUDED.first_name,
              last_name = EXCLUDED.last_name,
              email = EXCLUDED.email,
              user_type = EXCLUDED.user_type,
              phone_number = EXCLUDED.phone_number,
              is_active = EXCLUDED.is_active,
              modified_on = CURRENT_TIMESTAMP
          `,
        }
      );
    }
    stageTimer.mark("insertUsers");

    const usernameMap = await loadReferenceMap(client, "users", "username");
    for (const record of validRecords) {
      if (!record.supervisor_username) {
        continue;
      }

      const id = usernameMap.get(record.username.toLowerCase());
      const supervisorId = usernameMap.get(record.supervisor_username.toLowerCase());
      if (!id || !supervisorId || id === supervisorId) {
        continue;
      }

      await client.query(
        `
          UPDATE users
          SET supervisor_id = $1, modified_on = CURRENT_TIMESTAMP
          WHERE id = $2
        `,
        [supervisorId, id]
      );
    }
    stageTimer.mark("updateSupervisors");

    await client.query("COMMIT");
    totals.succeededRows = validRecords.length;
    const updatedRows = validRecords.filter((record) =>
      existingUsernames.has(record.username.toLowerCase())
    ).length;
    rowStats = {
      insertedRows: validRecords.length - updatedRows,
      updatedRows,
      failedRows: new Set(errors.map((error) => error.rowNumber)).size,
    };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }

  totals.failedRows = new Set(errors.map((error) => error.rowNumber)).size;
  const reportPath = writeErrorReport("users", errors);
  const result = summarizeResult("users", startedAt, totals, errors, reportPath, {
    stageTimingsMs: stageTimer.snapshot(),
    rowStats,
  });
  logEvent("ingestion_completed", {
    fileType: "users",
    totalRows: result.totalRows,
    succeededRows: result.succeededRows,
    failedRows: result.failedRows,
    rowStats: result.rowStats,
    processingTimeMs: result.processingTimeMs,
    stageTimingsMs: result.stageTimingsMs,
  });
  return result;
}

async function ingestMappings(filePath) {
  const client = await pool.connect();
  const startedAt = Date.now();
  const stageTimer = createStageTimer();
  const errors = [];
  const totals = { totalRows: 0, succeededRows: 0, failedRows: 0 };
  let rowStats = { insertedRows: 0, updatedRows: 0, failedRows: 0 };

  try {
    await validateCsvHeaders(filePath, EXPECTED_HEADERS.mappings);
    await client.query("BEGIN");
    const storeIdMap = await loadReferenceMap(client, "stores", "store_id");
    const userIdMap = await loadReferenceMap(client, "users", "username");
    const existingMappings = await client.query(
      "SELECT user_id, store_id, COALESCE(date::text, '') AS date FROM permanent_journey_plans"
    );
    const existingMappingKeys = new Set();
    for (const row of existingMappings.rows) {
      existingMappingKeys.add(`${row.user_id}|${row.store_id}|${row.date}`);
    }
    const fileSeenMappings = new Set();

    const batch = [];
    await collectCsvRows(filePath, (row, rowNumber) => {
      totals.totalRows += 1;
      const validation = validateMappingRow(
        row,
        rowNumber,
        fileSeenMappings,
        storeIdMap,
        userIdMap
      );

      if (validation.errors) {
        errors.push(...validation.errors);
        return;
      }

      const record = validation.record;
      const mappingKey = `${record.user_id}|${record.store_id}|${record.date ?? ""}`;
      fileSeenMappings.add(mappingKey);
      batch.push(record);
      totals.succeededRows += 1;
    });
    stageTimer.mark("parseAndValidate");

    const updatedRows = batch.filter((record) =>
      existingMappingKeys.has(`${record.user_id}|${record.store_id}|${record.date ?? ""}`)
    ).length;

    for (let index = 0; index < batch.length; index += INSERT_BATCH_SIZE) {
      await executeBatchedInsert(
        client,
        "permanent_journey_plans",
        ["user_id", "store_id", "date", "is_active"],
        batch.slice(index, index + INSERT_BATCH_SIZE),
        (record) => [record.user_id, record.store_id, record.date, record.is_active],
        {
          conflictClause: `
            ON CONFLICT (user_id, store_id, date) DO UPDATE SET
              is_active = EXCLUDED.is_active,
              modified_on = CURRENT_TIMESTAMP
          `,
        }
      );
    }
    stageTimer.mark("insertMappings");

    await client.query("COMMIT");
    rowStats = {
      insertedRows: batch.length - updatedRows,
      updatedRows,
      failedRows: new Set(errors.map((error) => error.rowNumber)).size,
    };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }

  totals.failedRows = new Set(errors.map((error) => error.rowNumber)).size;
  const reportPath = writeErrorReport("mappings", errors);
  const result = summarizeResult("mappings", startedAt, totals, errors, reportPath, {
    stageTimingsMs: stageTimer.snapshot(),
    rowStats,
  });
  logEvent("ingestion_completed", {
    fileType: "mappings",
    totalRows: result.totalRows,
    succeededRows: result.succeededRows,
    failedRows: result.failedRows,
    rowStats: result.rowStats,
    processingTimeMs: result.processingTimeMs,
    stageTimingsMs: result.stageTimingsMs,
  });
  return result;
}

module.exports = {
  ingestMappings,
  ingestStores,
  ingestUsers,
};
