# Suggestions.md — NSCF Digitisation Dashboard

> **Purpose:** Improvement ideas surfaced during sessions. Review and prioritise together with JC.
> Items are not tasks — they are proposals. Delete, defer, or promote to actual work as decisions are made.
> Updated by Claude when new ideas surface. Resolved items should be moved to a "Completed" section.

---

## Priority: High

### 1. Split `App.jsx` into tab modules
At ~3 900 lines, `App.jsx` is already hard to navigate. Each logical tab (`ProvinceTab`, `InstitutionsTab`, `DigitisationTrackerTab`, etc.) can be extracted to its own file under `src/tabs/`. Shared utilities (`normaliseProvince`, `parseRecord`, constants) belong in `src/utils/`.
- **Effort:** Medium — purely mechanical refactor, no logic changes
- **When to do it:** Before adding any new major feature; the cost of doing it grows with each addition

### 3. Environment variable validation on startup
If `.env` is missing or incomplete, the app silently fails on Supabase or Google Sheets calls. A startup check that logs clear errors when required env vars are absent would save debugging time.
- **Effort:** Small — add a guard in `main.jsx` or at the top of `App.jsx`

---

## Priority: Medium

### 4. Bundle GBIF proxy into Vite dev server
Currently requires two terminal windows (`node server.js` + `npm run dev`). Adding the proxy to `vite.config.js` as a `server.proxy` entry removes the need for a separate Express process during development.
- **Caveat:** The Express proxy is needed for production deployments where Vite is not running, so keep `server.js` as the production proxy
- **Effort:** Small config change

### 5. Offline / CDN failure handling for Leaflet
The map silently shows "Interactive map unavailable" if Leaflet CDN fails. Consider bundling Leaflet as an npm dependency (`npm install leaflet`) and importing it directly — eliminates the CDN dependency, improves reliability, and enables type support.
- **Effort:** Small — `npm install leaflet`, update import, remove dynamic script injection

### 6. Replace inline `window._saGeoJson` cache with React context or a module-level singleton
Using `window._saGeoJson` as a cache is a global variable anti-pattern. A module-level singleton (`let cachedGeoJson = null`) or a shared React context would be cleaner and avoid accidental collisions.
- **Effort:** Small refactor, no user-visible change

### 7. Add a "Export to CSV" button on filtered record views
Users drilling into an institution or province can filter records but can't export them. A client-side CSV export (using `Blob` + `URL.createObjectURL`) would make the dashboard useful for reporting without requiring backend changes.
- **Effort:** Medium — reusable export utility, add button to `InstDetailPage` and province drill-down

### 8. Type specimens dedicated view
Type specimens are flagged in the current UI but scattered across institutions. A dedicated "Type Specimens" tab or filter showing all `typeStatus !== null` records, sortable by institution and coverage, would be high value for NSCF's mission.
- **Effort:** Medium — new tab component, reuses existing `records` state

---

## Priority: Low / Future

### 9. Supabase backend for cross-device persistence
Currently IndexedDB means data only persists on the device where it was loaded. Saving processed records to Supabase would allow the dashboard to be used across devices without re-uploading CSVs.
- **Consideration:** Data volume (100k+ records) — will need pagination/filtering at the query layer

### 10. Progressive Web App (PWA) support
Adding a service worker and manifest would allow the dashboard to work offline after first load, which matters for users in low-connectivity environments (fieldwork, rural institutions).

### 11. Biome coverage tab improvement
The `BIOME_KEYWORDS` classification is heuristic-based (locality text matching). Consider integrating a proper bioregion polygon layer via SANBI's spatial data for accurate biome assignment.

### 12. GBIF scan resumability
If the GBIF scan is interrupted mid-way, all fetched data is lost. Adding checkpoint saves to IndexedDB every N records would allow resuming from where it left off.

### 13. Shared NSCF navbar as a proper component
`nscf-navbar-sketch.html` exists as a standalone demo. Promote this to a reusable React component (`src/components/NSCFNavbar.jsx`) so it can be consistently integrated across all NSCF portal dashboards.

### 14. Dark-mode-only vs. theme toggle
The entire UI is dark-mode-only. No action needed unless NSCF stakeholders request a light mode — but worth noting that the inline-style architecture makes theme switching possible without a CSS framework by swapping a palette object.

---

## Completed

### ~~1. Move `csvWorker.js` to `public/`~~ — done 2026-06-25

Created `public/` directory, moved file from project root. Worker path `new Worker("/csvWorker.js")` in `App.jsx` needed no change — Vite serves `public/` at the web root.

---

## Ideas parking lot (not yet assessed)

- Real-time collaboration: multiple users annotating the same collection records
- GBIF API v2 migration path (current API is v1)
- Institution-level export for reporting to funders
- Automated quality score recalculation when new CSV data is uploaded
