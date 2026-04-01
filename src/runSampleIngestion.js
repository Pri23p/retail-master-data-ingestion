const path = require("path");
const { initializeDatabase, resetDatabase, pool } = require("./db");

const {
  ingestMappings,
  ingestStores,
  ingestUsers,
} = require("./services/ingestionService");

async function main() {
  await initializeDatabase();
  await resetDatabase();
  const baseDir = path.join(__dirname, "..", "data");
  const steps = [
    ["stores", path.join(baseDir, "stores_master.csv"), ingestStores],
    ["users", path.join(baseDir, "users_master.csv"), ingestUsers],
    ["mappings", path.join(baseDir, "store_user_mapping.csv"), ingestMappings],
  ];

  for (const [label, filePath, handler] of steps) {
    const result = await handler(filePath);
    console.log(`\n=== ${label.toUpperCase()} ===`);
    console.log(JSON.stringify(result, null, 2));
  }

  await pool.end();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
