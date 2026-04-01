const fs = require("fs");
const path = require("path");

function normalizeText(value) {
  return String(value ?? "")
    .trim()
    .replace(/\s+/g, " ");
}

function canonicalizeLookup(value) {
  return normalizeText(value).toLowerCase();
}

function toNullableString(value, maxLength) {
  const normalized = normalizeText(value);
  if (!normalized) {
    return "";
  }
  return maxLength ? normalized.slice(0, maxLength) : normalized;
}

function parseBoolean(value) {
  const normalized = normalizeText(value).toLowerCase();
  if (["true", "1", "yes"].includes(normalized)) {
    return true;
  }
  if (["false", "0", "no"].includes(normalized)) {
    return false;
  }
  return null;
}

function isValidEmail(value) {
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(value);
}

function isValidPhone(value) {
  return /^\+?[0-9]{7,15}$/.test(value);
}

function isValidDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(value) && !Number.isNaN(Date.parse(value));
}

function writeErrorReport(fileType, errors) {
  const timestamp = new Date().toISOString().replace(/[:.]/g, "-");
  const fileName = `${fileType}-errors-${timestamp}.json`;
  const absolutePath = path.join(__dirname, "..", "reports", fileName);
  fs.writeFileSync(absolutePath, JSON.stringify(errors, null, 2), "utf8");
  return absolutePath;
}

function createStageTimer() {
  const startedAt = Date.now();
  const stages = {};

  return {
    mark(stageName) {
      stages[stageName] = Date.now() - startedAt;
    },
    snapshot() {
      return stages;
    },
  };
}

function logEvent(event, details) {
  console.log(
    JSON.stringify({
      timestamp: new Date().toISOString(),
      event,
      ...details,
    })
  );
}

function summarizeResult(fileType, startedAt, totals, errors, reportPath, extra = {}) {
  const result = {
    fileType,
    totalRows: totals.totalRows,
    succeededRows: totals.succeededRows,
    failedRows: totals.failedRows,
    processingTimeMs: Date.now() - startedAt,
    failurePolicy: "Skipped invalid rows and ingested valid rows.",
    errorReportPath: reportPath,
    errorsPreview: errors.slice(0, 25),
  };

  if (extra.stageTimingsMs) {
    result.stageTimingsMs = extra.stageTimingsMs;
  }

  if (extra.rowStats) {
    result.rowStats = extra.rowStats;
  }

  return result;
}

module.exports = {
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
};
