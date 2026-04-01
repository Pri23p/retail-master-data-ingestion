const fs = require("fs");
const path = require("path");
const { Pool } = require("pg");

const connectionString =
  process.env.DATABASE_URL || "postgresql://postgres:postgres@localhost:5432/infilect_assignment";

const pool = new Pool({
  connectionString,
});

function ensureRuntimeDirectories() {
  const dirs = [
    path.join(__dirname, "..", "uploads"),
    path.join(__dirname, "..", "reports"),
  ];

  for (const dir of dirs) {
    if (!fs.existsSync(dir)) {
      fs.mkdirSync(dir, { recursive: true });
    }
  }
}

async function initializeDatabase() {
  const schema = `
    CREATE TABLE IF NOT EXISTS store_brands (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS store_types (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS cities (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS states (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS countries (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS regions (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS stores (
      id SERIAL PRIMARY KEY,
      store_id VARCHAR(255) NOT NULL UNIQUE,
      store_external_id VARCHAR(255) DEFAULT '',
      name VARCHAR(255) NOT NULL,
      title VARCHAR(255) NOT NULL,
      store_brand_id INTEGER REFERENCES store_brands(id) ON DELETE SET NULL,
      store_type_id INTEGER REFERENCES store_types(id) ON DELETE SET NULL,
      city_id INTEGER REFERENCES cities(id) ON DELETE SET NULL,
      state_id INTEGER REFERENCES states(id) ON DELETE SET NULL,
      country_id INTEGER REFERENCES countries(id) ON DELETE SET NULL,
      region_id INTEGER REFERENCES regions(id) ON DELETE SET NULL,
      latitude DOUBLE PRECISION DEFAULT 0.0,
      longitude DOUBLE PRECISION DEFAULT 0.0,
      is_active BOOLEAN DEFAULT TRUE,
      created_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      modified_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      username VARCHAR(150) NOT NULL UNIQUE,
      first_name VARCHAR(150) DEFAULT '',
      last_name VARCHAR(150) DEFAULT '',
      email VARCHAR(254) NOT NULL,
      user_type INTEGER DEFAULT 1 CHECK (user_type IN (1, 2, 3, 7)),
      phone_number VARCHAR(32) DEFAULT '',
      supervisor_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
      is_active BOOLEAN DEFAULT TRUE,
      created_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      modified_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS permanent_journey_plans (
      id SERIAL PRIMARY KEY,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      store_id INTEGER NOT NULL REFERENCES stores(id) ON DELETE CASCADE,
      date DATE,
      is_active BOOLEAN DEFAULT TRUE,
      created_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      modified_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      UNIQUE(user_id, store_id, date)
    );

    CREATE INDEX IF NOT EXISTS idx_store_brands_lower_name ON store_brands (lower(name));
    CREATE INDEX IF NOT EXISTS idx_store_types_lower_name ON store_types (lower(name));
    CREATE INDEX IF NOT EXISTS idx_cities_lower_name ON cities (lower(name));
    CREATE INDEX IF NOT EXISTS idx_states_lower_name ON states (lower(name));
    CREATE INDEX IF NOT EXISTS idx_countries_lower_name ON countries (lower(name));
    CREATE INDEX IF NOT EXISTS idx_regions_lower_name ON regions (lower(name));
  `;

  await pool.query(schema);
  await pool.query("DROP TABLE IF EXISTS ingestion_jobs");
}

async function resetDatabase() {
  await pool.query(`
    TRUNCATE TABLE
      permanent_journey_plans,
      users,
      stores,
      store_brands,
      store_types,
      cities,
      states,
      countries,
      regions
    RESTART IDENTITY CASCADE
  `);
}

ensureRuntimeDirectories();

module.exports = {
  pool,
  initializeDatabase,
  resetDatabase,
};
