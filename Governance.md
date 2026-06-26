# Governance.md — NSCF Digitisation Dashboard

> **Purpose:** Durable log of decisions, constraints, and session history.
> Read this at the start of every Claude session before touching any code.
> Update at the end of every session.

---

## Active decisions & constraints

| # | Decision | Rationale | Date |
|---|----------|-----------|------|
| 1 | Single-file React app (`App.jsx`) | Prototype phase — avoid premature module splitting | Early dev |
| 2 | Inline styles only — no CSS framework | Keeps the file self-contained; no build-time style tooling needed | Early dev |
| 3 | GBIF proxy (`server.js`) on port 3001 | CORS block from browser to `api.gbif.org` requires a local proxy | Early dev |
| 4 | IndexedDB for session persistence | Large GBIF datasets (100k+ records) cannot live in localStorage; chunked at 5 000 records | Early dev |
| 5 | `csvWorker.js` in `public/` | Moved from project root to `public/` on 2026-06-25 — Vite serves `public/` at web root, so path `/csvWorker.js` unchanged | 2026-06-25 |
| 6 | Supabase client imported but not fully wired | Future backend integration; present as scaffold | Early dev |
| 7 | Province normalisation via static alias map | GBIF locality text is inconsistent — alias map maps cities/towns to canonical province names | Early dev |
| 8 | SADC scope: 16 countries | Defined in `SADC_COUNTRIES` constant; scope is southern African collections only | Early dev |

---

## Open questions / unresolved issues

- [ ] Where will the final app be hosted? (Vercel? Internal server?)
- [ ] Should Supabase replace IndexedDB for cross-device session persistence?
- [ ] When should `App.jsx` be split into separate tab files?
- [ ] How will the NSCF navbar be integrated — shared npm package? iFrame? Copy-paste?
- [ ] Is there a production Google Sheet URL, or is the dev sheet the same as prod?
- [x] ~~csvWorker.js — move to `public/` folder~~ — done 2026-06-25

---

## Session log

### Session 2 — 2026-06-25
**Work done:**
- Moved `csvWorker.js` from project root to `public/csvWorker.js`
- Created `public/` directory (it did not exist)
- Confirmed Worker path `new Worker("/csvWorker.js")` in `App.jsx:3443` needed no change — Vite serves `public/` at web root

**Decisions made:**
- No Worker path change needed: Vite's `public/` convention maps to `/` URL, so `/csvWorker.js` already correct

**Files changed:**
- `public/csvWorker.js` — new location (moved from root)
- `CLAUDE.md` — updated file table and known issues
- `Governance.md` — updated decision #5, resolved open question, added session log
- `MEMORY.md` — updated csvWorker location fact
- `Suggestions.md` — moved suggestion #1 to Completed

---

### Session 1 — 2026-06-25
**Work done:**
- Initial project review by JC Steenkamp
- Created four governance / memory files: `CLAUDE.md`, `Governance.md`, `MEMORY.md`, `Suggestions.md`

**Decisions made:**
- Establish session governance workflow: read Governance.md at start, update all four files at close
- File structure and project conventions documented for first time

**Context:**
- Project is in active prototype phase on branch `jcs_dev_branch`
- Codebase is a single React file with ~3 900 lines covering multiple tabs (Institutions, Province Atlas, Digitisation Tracker, GBIF Catalogue, Temporal Trends, Biomes)
- Supabase dependency present but not fully utilised yet
- Digitisation Tracker tab reads from a Google Sheet CSV URL

---

## Architectural notes

- **No external UI library** — all components hand-written with inline styles
- **Leaflet** loaded dynamically from CDN with a 5-second timeout and graceful fallback
- **Province GeoJSON** fetched once from GitHub CDN, cached in `window._saGeoJson`; fallback to embedded simplified polygons for offline use
- **GBIF scan engine** uses XHR with retry (3 attempts, exponential backoff) to tolerate flaky API responses
- **Stop flag** (`_stopFlag`) is a module-level boolean — only one scan can run at a time

---

## Stakeholders

| Role | Name / Entity |
|------|--------------|
| Developer / owner | JC Steenkamp |
| Client / end-user organisation | Natural Science Collections Facility (NSCF), South Africa |
| Data source | GBIF (Global Biodiversity Information Facility) |
| Supporting network | SABONET (southern African botanical network) |
