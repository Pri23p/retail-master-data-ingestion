const path = require("path");
const { initializeDatabase, resetDatabase, pool } = require("./db");
const { ingestStores } = require("./services/ingestionService");

async function main() {
  await initializeDatabase();
  await resetDatabase();
  const filePath = path.join(__dirname, "..", "data", "stores_master_500k.csv");
  const result = await ingestStores(filePath);
  console.log(JSON.stringify(result, null, 2));
  await pool.end();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
