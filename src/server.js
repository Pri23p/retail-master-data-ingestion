const express = require("express");
const multer = require("multer");
const path = require("path");
const fs = require("fs");
const { initializeDatabase } = require("./db");

const {
  ingestMappings,
  ingestStores,
  ingestUsers,
} = require("./services/ingestionService");

const app = express();
const port = Number(process.env.PORT || 3000);

const uploadDir = path.join(__dirname, "..", "uploads");
const storage = multer.diskStorage({
  destination: (_req, _file, cb) => cb(null, uploadDir),
  filename: (_req, file, cb) => {
    const safeName = `${Date.now()}-${file.originalname.replace(/\s+/g, "-")}`;
    cb(null, safeName);
  },
});

const upload = multer({
  storage,
  fileFilter: (_req, file, cb) => {
    if (!file.originalname.toLowerCase().endsWith(".csv")) {
      cb(new Error("Only CSV files are allowed."));
      return;
    }
    cb(null, true);
  },
});

function withUpload(handler) {
  return async (req, res) => {
    if (!req.file) {
      res.status(400).json({ error: "A CSV file is required in the 'file' field." });
      return;
    }

    try {
      const result = await handler(req.file.path);
      res.json(result);
    } catch (error) {
      res.status(500).json({
        error: "Failed to process file.",
        details: error.message,
      });
    } finally {
      if (req.file?.path && fs.existsSync(req.file.path)) {
        fs.unlinkSync(req.file.path);
      }
    }
  };
}

app.get("/health", (_req, res) => {
  res.json({ status: "ok" });
});

app.get("/", (_req, res) => {
  res.json({
    message: "API running",
    health: "/health",
    endpoints: [
      "/api/upload/stores",
      "/api/upload/users",
      "/api/upload/mappings",
    ],
  });
});

app.post("/api/upload/stores", upload.single("file"), withUpload(ingestStores));
app.post("/api/upload/users", upload.single("file"), withUpload(ingestUsers));
app.post("/api/upload/mappings", upload.single("file"), withUpload(ingestMappings));

app.use((error, _req, res, _next) => {
  res.status(400).json({
    error: error.message || "Request failed.",
  });
});

async function startServer() {
  await initializeDatabase();
  app.listen(port, () => {
    console.log(`Server running on http://localhost:${port}`);
  });
}

if (require.main === module) {
  startServer().catch((error) => {
    console.error("Failed to start server:", error.message);
    process.exit(1);
  });
}

module.exports = app;
