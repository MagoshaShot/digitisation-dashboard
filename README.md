# NSCF Digitisation Dashboard

A web-based dashboard for tracking the digitisation progress of natural science collections across the SADC region. Built for the **Natural Science Collections Facility (NSCF)**, it supports two workflows — specimen imaging and archival document scanning — and integrates with GBIF occurrence data.

This is the start of a prototype portal that will connect the VM, VL, as well as the digitisation and collection impact (Need to look at this and how it works) dashboards. A data portal in essence.

---

## Features

- Load and parse large GBIF CSV exports (streamed, no browser freeze)
- Live GBIF API scan across 16 SADC countries
- Digitisation tracker linked to a Google Sheet (collection bundle status)
- Province map, biome coverage, temporal trends, and priority scoring
- IndexedDB caching — data persists across page refreshes

---

## Prerequisites

Make sure you have the following installed:

| Tool | Version | Download |
|------|---------|----------|
| Node.js | 18 or later | https://nodejs.org |
| npm | comes with Node.js | — |

To check if they're installed, open a terminal and run:

```bash
node -v
npm -v
```

---

## Installation

### macOS

Open **Terminal** (Applications → Utilities → Terminal) and run:

```bash
# 1. Clone the repository
git clone https://github.com/YOUR_USERNAME/digitisation-dashboard.git

# 2. Navigate into the project folder
cd digitisation-dashboard

# 3. Install dependencies
npm install

# 4. Install the proxy server dependencies
npm install express http-proxy-middleware cors
```

### Windows

Open **Command Prompt** or **PowerShell** and run:

```cmd
# 1. Clone the repository
git clone https://github.com/YOUR_USERNAME/digitisation-dashboard.git

# 2. Navigate into the project folder
cd digitisation-dashboard

# 3. Install dependencies
npm install

# 4. Install the proxy server dependencies
npm install express http-proxy-middleware cors
```

---

## Running the App

The dashboard requires **two processes** running at the same time — the GBIF proxy server and the Vite development server. You will need **two terminal windows** open simultaneously.

### Step 1 — Start the GBIF Proxy Server

This proxy forwards requests to the GBIF API and avoids CORS issues in the browser.

**macOS / Windows:**

```bash
node server.js
```

You should see:

```
✅  GBIF proxy running at http://localhost:3001
   Health check: http://localhost:3001/health
   Example:      http://localhost:3001/gbif/v1/occurrence/search?country=ZA&limit=5
```

Leave this terminal open.

### Step 2 — Start the React App

Open a **second terminal**, navigate to the project folder, and run:

```bash
npm run dev
```

You should see:

```
VITE v7.x.x  ready in XX ms

  ➜  Local:   http://localhost:3000/
```

### Step 3 — Open the Dashboard

Open your browser and go to:

```
http://localhost:3000
```

---

## Stopping the App

In each terminal, press **Ctrl + C** to stop the process.

---

## Quick Reference — Common Commands

| Command | What it does |
|---------|-------------|
| `node server.js` | Starts the GBIF proxy server on port 3001 |
| `npm run dev` | Starts the React dashboard on port 3000 |
| `npm install` | Installs all project dependencies |
| `Ctrl + C` | Stops the running process in the terminal |

---

## Project Structure

```
digitisation-dashboard/
├── public/
│   └── csvWorker.js        # Web worker for streaming CSV parsing
├── src/
│   └── App.jsx             # Main React application
├── server.js               # Express GBIF proxy server
├── index.html
├── vite.config.js
└── package.json
```

---

## Loading Data

### Option A — Upload a GBIF CSV
Click **Load GBIF CSV** in the top right and select a CSV exported from [GBIF.org](https://www.gbif.org). Large files are streamed in batches and cached locally.

### Option B — Live GBIF Scan
Go to the **GBIF Catalogue** tab and click **Start Full Scan** to fetch live occurrence data across all 16 SADC countries. Requires the proxy server to be running.

### Option C — Digitisation Tracker
The **📷 Digitisation** tab loads automatically from the linked Google Sheet. The sheet must be shared publicly (Anyone with the link → Viewer).

---

## Troubleshooting

**White screen on launch**
- Make sure both `node server.js` and `npm run dev` are running in separate terminals
- Check that nothing else is using port 3000 — if so, stop it with `kill <PID>` (macOS) or end the process in Task Manager (Windows)

**404 on csvWorker.js**
- Make sure `csvWorker.js` is inside the `public/` folder, not the root (Double check this, because the file is currently inthe root and not in a public folder... no 404 issues yet)

**Google Sheet not loading**
- The sheet must be set to "Anyone with the link can view" in Google Sheets sharing settings

---

## License

Internal tool — Natural Science Collections Facility (NSCF), South Africa.
