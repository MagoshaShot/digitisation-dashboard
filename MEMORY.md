# MEMORY.md — NSCF Digitisation Dashboard

> **Purpose:** Persistent facts about the project, user preferences, and non-obvious patterns that would otherwise be re-derived from scratch each session.
> Updated by Claude at session close when new durable facts emerge.
> Facts here supplement (not replace) reading the actual code.

---

## User / collaborator

- **Name:** JC Steenkamp
- **Email:** chris.steenkamp@live.com
- **Git identity:** JC Steenkamp
- **Role:** Developer + project owner — building this as an NSCF prototype

---

## Project identity

- **Official name:** NSCF Digitisation Dashboard
- **Repo name (npm):** `gbif-sadc-dashboard`
- **Active branch:** `jcs_dev_branch`
- **Intended scope:** Prototype data portal connecting VM, VL, Digitisation, and Collection Impact dashboards for NSCF

---

## Non-obvious code facts

- `public/csvWorker.js` is a **Web Worker** (not a Node module) — it runs in the browser thread, uses `self.onmessage`, and communicates via `postMessage`. Moved from project root to `public/` on 2026-06-25; Worker path in `App.jsx` (`/csvWorker.js`) needed no change.
- Province normalisation (`PROVINCE_ALIASES`) maps hundreds of South African town/city names to canonical province names — this is intentional and comprehensive, not a copy-paste mistake.
- The embedded `SA_PROVINCES_GEOJSON` constant is a simplified fallback polygon set. The app also tries to fetch a higher-resolution GeoJSON from GitHub CDN at runtime (`window._saGeoJson`).
- `_stopFlag` in `App.jsx` is a module-level variable — it's not in React state intentionally, because it needs to be readable from inside async loops without stale closure issues.
- IndexedDB database name is `"sabonet"` — named after the SABONET biodiversity network, not a typo.
- GBIF proxy strips the `/gbif` prefix: requests to `localhost:3001/gbif/v1/...` become `api.gbif.org/v1/...`.
- Supabase is imported from `@supabase/supabase-js` but the `createClient` call is present — it's scaffolded for future integration.

---

## Preferences & patterns observed

- Prefers inline styles over CSS files — established convention, do not break it
- Single-file architecture (`App.jsx`) — do not split unless explicitly asked
- Dark green / purple / orange colour palette is intentional brand identity (not arbitrary)
- "Did you know?" facts about biodiversity during CSV loading — user cares about the educational layer of the UI
- Collection insights / suggestions panel per institution (CRITICAL/HIGH/MED/GOOD tags) — user values actionable data, not just metrics

---

## Data domain knowledge

- **Type specimens** are irreplaceable reference specimens from when a species was first formally described — always flag if unimaged
- **PRESERVED_SPECIMEN** is the GBIF basis-of-record for herbarium / museum specimens (as opposed to observations)
- **Georeferencing** = adding GPS coordinates to historical locality text — improves discoverability
- SADC region = Southern African Development Community (16 member states)
- SABONET = Southern African Botanical Network — coordinating plant collection data since the 1990s
- Less than 30% of global natural history collections are digitised — context for urgency scoring

---

## Environment / infrastructure

- Dev: `npm start` runs proxy (port 3001) + React (port 3000) concurrently
- `.env` holds Supabase credentials and Google Sheets URL — never commit
- Leaflet loaded from CDN (`unpkg.com/leaflet@1.9.4`) — requires internet access for full map functionality
- Google Sheet must be set to "Anyone with link can view" for the Digitisation tab to load
