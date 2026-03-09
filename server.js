/**
 * server.js — GBIF API Proxy
 * Sits on localhost:3001 and forwards requests to api.gbif.org,
 * adding CORS headers so the browser can call it freely.
 *
 * Usage:
 *   npm install express http-proxy-middleware cors
 *   node server.js
 *
 * Then start your React app as normal (npm run dev / npm start).
 */

const express = require("express");
const cors = require("cors");
const { createProxyMiddleware } = require("http-proxy-middleware");

const app = express();
const PORT = 3001;

// Allow all origins during local development
app.use(cors());

// Health-check — open http://localhost:3001/health to confirm it's running
app.get("/health", (req, res) => {
  res.json({ status: "ok", message: "GBIF proxy is running" });
});

// Proxy /gbif/* → https://api.gbif.org/*
app.use(
  "/gbif",
  createProxyMiddleware({
    target: "https://api.gbif.org",
    changeOrigin: true,
    pathRewrite: { "^/gbif": "" }, // strip /gbif prefix before forwarding
    on: {
      proxyReq: (proxyReq, req) => {
        console.log(`[GBIF] ${req.method} ${req.path} → https://api.gbif.org${proxyReq.path}`);
      },
      error: (err, req, res) => {
        console.error("[GBIF proxy error]", err.message);
        res.status(502).json({ error: "Proxy error", detail: err.message });
      },
    },
  })
);

app.listen(PORT, () => {
  console.log(`\n✅  GBIF proxy running at http://localhost:${PORT}`);
  console.log(`   Health check: http://localhost:${PORT}/health`);
  console.log(`   Example:      http://localhost:${PORT}/gbif/v1/occurrence/search?country=ZA&limit=5\n`);
});