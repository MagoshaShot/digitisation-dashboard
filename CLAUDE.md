# CLAUDE.md — NSCF Digitisation Dashboard

## Project path

```text
/Users/klippies/Projects/Coding/github_repository_clones/tmp/digitisation-dashboard
```

Use this path when opening the project in any tool (opencode, terminal, IDE) outside of Claude Code.

---

## Session lifecycle (mandatory)

**On session start:** Read `Governance.md` before doing any work. It contains active decisions, known constraints, and session history that must inform your actions.

**On session close (when user signals done / goodbye):** Update all four governance files:
- `CLAUDE.md` — update if project conventions or context changed
- `Governance.md` — log the session: date, what was worked on, decisions made, open questions
- `MEMORY.md` — persist any new durable facts about the project, user preferences, or non-obvious patterns
- `Suggestions.md` — add or revise improvement ideas surfaced during the session

---

## Project overview

**NSCF Digitisation Dashboard** — a prototype web portal for the Natural Science Collections Facility (NSCF), South Africa. Tracks digitisation progress of natural history specimen collections across the SADC region (16 countries). Eventually intended to connect multiple dashboards: VM (Virtual Museum), VL (Virtual Library), digitisation tracker, and collection impact.

**Owner / primary user:** JC Steenkamp (git user: JC Steenkamp)

---

## Tech stack

| Layer | Technology |
|-------|-----------|
| Frontend | React 18, JSX, Vite 7 |
| Proxy server | Express 4, `http-proxy-middleware` |
| Maps | Leaflet 1.9.4 (loaded dynamically from CDN) |
| Database (backend) | Supabase (client imported, not yet heavily wired) |
| Data persistence | IndexedDB (`sabonet` database, chunked at 5 000 records) |
| CSV parsing | Web Worker (`csvWorker.js`) — streams large GBIF exports |
| Styling | Pure inline styles — no CSS framework, no external stylesheet |

---

## Key files

| File | Purpose |
|------|---------|
| `src/App.jsx` | Entire frontend (~3 900 lines) — all tabs, components, data logic |
| `public/csvWorker.js` | Web Worker for streaming CSV parsing; served from `public/` so Vite exposes it at `/csvWorker.js` |
| `server.js` | Express GBIF proxy on port 3001 — strips `/gbif` prefix, forwards to `api.gbif.org` |
| `vite.config.js` | Vite build config |
| `.env` | Environment variables (Supabase keys, sheet URLs — not committed) |

---

## Data sources

1. **GBIF API** (via proxy): live scans across 16 SADC countries, `PRESERVED_SPECIMEN` occurrences, 300 records/page, paginated with retries
2. **GBIF CSV export**: user-uploaded files, streamed through Web Worker in 10 000-record batches
3. **Google Sheets**: Digitisation Tracker tab — sheet must be publicly viewable; URL in `.env`
4. **Supabase**: partially wired (client imported, not all tabs connected yet)

---

## Running locally

```bash
# Start both proxy + dev server concurrently
npm start

# Or separately:
node server.js          # GBIF proxy on :3001
npm run dev             # React app on :3000
```

---

## App architecture

- **Single-file React app** — all components and logic in `src/App.jsx`
- **Tabs** (confirmed from code): Overview/Stats, Institutions, Province Atlas (Leaflet map), GBIF Catalogue, Digitisation Tracker, Temporal Trends, Biomes
- **IndexedDB** caching: records stored in 5 000-record chunks; restored on page reload with a fullscreen loading screen
- **Province normalisation**: `PROVINCE_ALIASES` — maps hundreds of city/town names to canonical province names
- **Institution normalisation**: `INST_CODE_MAP` — maps variant codes to canonical institution codes; `INST_FULL_NAME` maps codes to full names
- **SADC scope**: 16 countries defined in `SADC_COUNTRIES`; SADC-holding institutions in `SADC_INST_CODES`

---

## Coding conventions

- **All styling is inline** — do not introduce CSS files, Tailwind, or CSS-in-JS libraries
- **No external component libraries** — no shadcn, MUI, etc.
- **No comments on obvious logic** — only comment non-obvious invariants or workarounds
- **Colour palette**: green `#64b67a`, purple `#8275ab`, orange `#f19b41`, red-orange `#e05a2b`, off-white `#f9fbfa`
- **Font**: `'Roboto'` for headings/values, `'Roboto Mono'` for labels/codes/stats (loaded via CDN in `index.html`)
- **Single-file rule**: keep all components in `App.jsx` unless the file becomes unmanageable — do not split prematurely

---

## Known issues / debt

- ~~`csvWorker.js` at project root~~ — moved to `public/csvWorker.js` (resolved)
- Supabase client is imported but only partially used
- GeoJSON for province boundaries fetched from GitHub CDN at runtime — can fail offline; fallback to embedded simplified polygon is in place
- Large CSV files (>500k rows): performance may degrade — IndexedDB chunking mitigates this
- `App.jsx` is very large; if splitting becomes necessary, split by tab

---

## Branch strategy

- Active dev branch: `jcs_dev_branch`
- Main / stable: `main`
- PR to `main` when feature is stable

---

## Environment variables (`.env`)

Not committed. Contains at minimum:
- Supabase URL + anon key
- Google Sheets CSV export URL for Digitisation Tracker

---

## Figma / design

- NSCF Shared Navbar sketch exists at `nscf-navbar-sketch.html` (standalone HTML demo)
- Portal vision: unified navbar across VM, VL, Digitisation, Impact dashboards
