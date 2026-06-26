from pathlib import Path

root = Path(__file__).parent
app_path = root / 'src' / 'App.jsx'
csv_path = root / 'csvWorker.js'

app_text = app_path.read_text(encoding='utf-8')

# Remove BIOME_KEYWORDS block and classifyBiome function
start = app_text.find('const BIOME_KEYWORDS = {')
if start != -1:
    end = app_text.find('const PALETTE = [', start)
    if end != -1:
        app_text = app_text[:start] + app_text[end:]

start = app_text.find('function classifyBiome(loc = "", prov = "") {')
if start != -1:
    end = app_text.find('function normaliseKingdom(k) {', start)
    if end != -1:
        app_text = app_text[:start] + app_text[end:]

# Remove biome map and helper block
start = app_text.find('// ─── Biome map centres & zoom (matched to biomes2006.jpg reference) ──────────')
end = app_text.find('// ─── Main App ─────────────────────────────────────────────────────────────────', start)
if start != -1 and end != -1:
    app_text = app_text[:start] + app_text[end:]

# Remove biome tab section entirely
start = app_text.find('{/* ══ BIOMES ══ */}')
end = app_text.find('{/* ══ PROVINCE MAP — kept mounted to preserve Leaflet instance ══ */}', start)
if start != -1 and end != -1:
    app_text = app_text[:start] + app_text[end:]

app_path.write_text(app_text, encoding='utf-8')

csv_text = csv_path.read_text(encoding='utf-8')
start = csv_text.find('const BIOME_KEYWORDS = {')
if start != -1:
    end = csv_text.find('const PALETTE = [', start)
    if end != -1:
        csv_text = csv_text[:start] + csv_text[end:]

start = csv_text.find('function classifyBiome(loc, prov) {')
if start != -1:
    end = csv_text.find('function normaliseKingdom(k) {', start)
    if end != -1:
        csv_text = csv_text[:start] + csv_text[end:]

csv_text = csv_text.replace('    biome:        classifyBiome(get(ix.locality)||get(ix.county)||"", province),\n', '')

csv_path.write_text(csv_text, encoding='utf-8')

print('removed biomes')
