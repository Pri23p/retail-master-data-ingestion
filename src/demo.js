const path = require("path");
const { initializeDatabase, resetDatabase } = require("./db");
const { ingestMappings, ingestStores, ingestUsers } = require("./services/ingestionService");
const app = require("./server");

async function main() {
  await initializeDatabase();
  await resetDatabase();
  app.listen(process.env.PORT || 3000, () => {
    console.log("Server running on http://localhost:3000");
  });

  const baseDir = path.join(__dirname, "..", "data");
  const steps = [
    ["stores", path.join(baseDir, "stores_master.csv"), ingestStores],
    ["users", path.join(baseDir, "users_master.csv"), ingestUsers],
    ["mappings", path.join(baseDir, "store_user_mapping.csv"), ingestMappings],
  ];

  for (const [label, filePath, handler] of steps) {
    const result = await handler(filePath);
    console.log(`\n=== ${label.toUpperCase()} AUTO-INGEST ===`);
    console.log(JSON.stringify(result, null, 2));
  }

  console.log("\nHealth check: http://localhost:3000/health");
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
