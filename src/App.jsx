import { useState, useEffect, useRef, useCallback, useMemo, Component } from "react";
import { createClient } from "@supabase/supabase-js";

// ─── IndexedDB persistence ────────────────────────────────────────────────────
// Stores records in chunks of 5 000 so no single put() blocks the main thread.
// DB: "sabonet" / objectStore: "chunks" (keyPath: id) + "meta" (keyPath: key)
const IDB_NAME    = "sabonet";
const IDB_VER     = 1;
const CHUNK_SIZE  = 5000;

function idbOpen() {
  return new Promise((res, rej) => {
    const req = indexedDB.open(IDB_NAME, IDB_VER);
    req.onupgradeneeded = e => {
      const db = e.target.result;
      if (!db.objectStoreNames.contains("chunks")) db.createObjectStore("chunks", { keyPath: "id" });
      if (!db.objectStoreNames.contains("meta"))   db.createObjectStore("meta",   { keyPath: "key" });
    };
    req.onsuccess = e => res(e.target.result);
    req.onerror   = e => rej(e.target.error);
  });
}

async function idbSave(records, meta) {
  try {
    const db = await idbOpen();
    const tx = db.transaction(["chunks", "meta"], "readwrite");
    const chunkStore = tx.objectStore("chunks");
    const metaStore  = tx.objectStore("meta");
    // Clear old data first
    await new Promise((res, rej) => { const r = chunkStore.clear(); r.onsuccess = res; r.onerror = rej; });
    // Write in chunks
    const totalChunks = Math.ceil(records.length / CHUNK_SIZE);
    for (let i = 0; i < totalChunks; i++) {
      const slice = records.slice(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE);
      await new Promise((res, rej) => { const r = chunkStore.put({ id: i, data: slice }); r.onsuccess = res; r.onerror = rej; });
    }
    await new Promise((res, rej) => { const r = metaStore.put({ key: "info", ...meta, chunks: totalChunks }); r.onsuccess = res; r.onerror = rej; });
    db.close();
  } catch(e) { console.warn("idbSave failed:", e); }
}

async function idbLoad(cb, onProgress) {
  try {
    const db = await idbOpen();
    const tx = db.transaction(["chunks", "meta"], "readonly");
    const metaResult = await new Promise((res, rej) => { const r = tx.objectStore("meta").get("info"); r.onsuccess = e => res(e.target.result); r.onerror = rej; });
    if (!metaResult || !metaResult.chunks) { db.close(); cb(null, {}); return; }
    const { chunks: totalChunks, ...meta } = metaResult;
    const all = [];
    for (let i = 0; i < totalChunks; i++) {
      const chunk = await new Promise((res, rej) => { const r = tx.objectStore("chunks").get(i); r.onsuccess = e => res(e.target.result); r.onerror = rej; });
      if (chunk && chunk.data) for (const rec of chunk.data) all.push(rec);
      if (onProgress) onProgress(all.length, meta.total || 0, i + 1, totalChunks);
    }
    db.close();
    cb(all, meta);
  } catch(e) { console.warn("idbLoad failed:", e); cb(null, {}); }
}

async function idbClear() {
  try {
    const db = await idbOpen();
    const tx = db.transaction(["chunks", "meta"], "readwrite");
    tx.objectStore("chunks").clear();
    tx.objectStore("meta").clear();
    db.close();
  } catch(e) { console.warn("idbClear failed:", e); }
}
// ─────────────────────────────────────────────────────────────────────────────

class ErrorBoundary extends Component {
  constructor(props) { super(props); this.state = { error: null }; }
  static getDerivedStateFromError(e) { return { error: e }; }
  render() {
    if (this.state.error) {
      return (
        <div style={{ padding:40, background:"#0f1a14", color:"#e05a2b", fontFamily:"monospace", minHeight:"100vh" }}>
          <div style={{ fontSize:18, marginBottom:16 }}>⚠️ Render error — please report this</div>
          <pre style={{ fontSize:12, color:"rgba(255,100,100,0.8)", whiteSpace:"pre-wrap" }}>{this.state.error?.message}{"\n\n"}{this.state.error?.stack}</pre>
          <button onClick={() => this.setState({ error: null })} style={{ marginTop:24, padding:"8px 20px", background:"rgba(251,113,133,0.15)", border:"1px solid #e05a2b", color:"#e05a2b", borderRadius:8, cursor:"pointer", fontSize:13 }}>
            Try to recover
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}


const PROXY_BASE = "http://localhost:3001/gbif/v1";
const PAGE_SIZE  = 300;

const SADC_COUNTRIES = [
  { code:"ZA", name:"South Africa" }, { code:"ZW", name:"Zimbabwe"   },
  { code:"ZM", name:"Zambia"       }, { code:"BW", name:"Botswana"   },
  { code:"NA", name:"Namibia"      }, { code:"MZ", name:"Mozambique" },
  { code:"MW", name:"Malawi"       }, { code:"TZ", name:"Tanzania"   },
  { code:"LS", name:"Lesotho"      }, { code:"SZ", name:"Eswatini"   },
  { code:"AO", name:"Angola"       }, { code:"CD", name:"DR Congo"   },
  { code:"MG", name:"Madagascar"   }, { code:"SC", name:"Seychelles" },
  { code:"MU", name:"Mauritius"    }, { code:"CG", name:"Congo"      },
];

const INST_CODE_MAP = {
  PRE:"SANBI",NBGPRET:"SANBI",SANBI:"SANBI",NBG:"NBG",SAM:"SAM",GRA:"GRA",
  NH:"NH",BOL:"BOL",TM:"TM",TMSA:"TM",NMB:"NMB",NMSA:"NMSA",AMG:"AMG",
  AMGS:"AMG",BP:"BP","SAM-PK":"SAM",RC:"RC",PPRI:"PPRI",ARC:"ARC",
  SAMC:"SAM",SAIAB:"SAIAB",
  BULB:"BULB",BNHM:"BNHM",ZIM:"ZIM",MAL:"MAL",
  MOZ:"MOZ",NAM:"NAM",BOT:"BOT",ZAM:"ZAM",TAN:"TAN",ANG:"ANG",
  LMA:"MOZ",MIKU:"MAL",
  K:"K",BM:"BM",E:"E",P:"P",B:"B",M:"M",
  MO:"MO",NY:"NY",US:"US",L:"L",WAG:"WAG",
  BR:"BR",S:"S",C:"C",Z:"Z",COI:"COI",EA:"EA",
};

const PALETTE = [
  "#64b67a","#8275ab","#f19b41","#f9fbfa","#787a7c","#4a9960",
  "#6a5f99","#d4853a","#82c994","#a095c4","#f7b574","#c8cac9",
  "#3d8a56","#5a4f87","#c47820","#b0d4bb",
];

const fmt = (n) => (n || 0).toLocaleString();
const pct = (a, b) => {
  if (b <= 0) return "0";
  const v = (a / b) * 100;
  return v >= 100 ? "100" : v.toFixed(2);
};

function normaliseInstitution(code) {
  if (!code) return "OTHER";
  const up = code.toUpperCase();
  return INST_CODE_MAP[up] || up;
}

function normaliseKingdom(k) {
  if (!k) return "Other";
  const u = k.toLowerCase();
  if (u === "plantae")   return "Plantae";
  if (u === "animalia")  return "Animalia";
  if (u === "fungi")     return "Fungi";
  if (u === "chromista") return "Chromista";
  if (u === "bacteria" || u === "archaea") return "Bacteria/Archaea";
  return "Other";
}

function normaliseTypeStatus(t) {
  if (!t || t.trim() === "" || t.toUpperCase() === "NOTATYPE" || t.toUpperCase() === "NA") return null;
  return t.trim();
}

// ─── Province name normaliser ─────────────────────────────────────────────────
const PROVINCE_ALIASES = {
  // South Africa — provinces
  "western cape":"Western Cape","western_cape":"Western Cape","wc":"Western Cape",
  "eastern cape":"Eastern Cape","eastern_cape":"Eastern Cape","ec":"Eastern Cape",
  "northern cape":"Northern Cape","northern_cape":"Northern Cape","nc":"Northern Cape",
  "north west":"North West","north_west":"North West","nw":"North West","northwest":"North West",
  "free state":"Free State","free_state":"Free State","fs":"Free State","vrystaat":"Free State",
  "kwazulu-natal":"KwaZulu-Natal","kwazulu natal":"KwaZulu-Natal","kzn":"KwaZulu-Natal","natal":"KwaZulu-Natal","kwa-zulu natal":"KwaZulu-Natal",
  "gauteng":"Gauteng","gp":"Gauteng","pwv":"Gauteng",
  "limpopo":"Limpopo","lp":"Limpopo","northern transvaal":"Limpopo","northern province":"Limpopo",
  "mpumalanga":"Mpumalanga","mp":"Mpumalanga","eastern transvaal":"Mpumalanga",
  // South Africa — historical / common names that appear in GBIF locality text
  "cape province":"Western Cape","cape town":"Western Cape","cape":"Western Cape","stellenbosch":"Western Cape","paarl":"Western Cape","george":"Western Cape","knysna":"Western Cape","oudtshoorn":"Western Cape","worcester":"Western Cape","hermanus":"Western Cape","mossel bay":"Western Cape","swellendam":"Western Cape",
  "grahamstown":"Eastern Cape","makhanda":"Eastern Cape","port elizabeth":"Eastern Cape","gqeberha":"Eastern Cape","east london":"Eastern Cape","bhisho":"Eastern Cape","uitenhage":"Eastern Cape","graaf-reinet":"Eastern Cape","graaff-reinet":"Eastern Cape","cradock":"Eastern Cape","queenstown":"Eastern Cape","king william's town":"Eastern Cape","komani":"Eastern Cape","aliwal north":"Eastern Cape","jeffreys bay":"Eastern Cape","humansdorp":"Eastern Cape","addo":"Eastern Cape","uitenhage":"Eastern Cape","bathurst":"Eastern Cape","peddie":"Eastern Cape","fort beaufort":"Eastern Cape","cathcart":"Eastern Cape","stutterheim":"Eastern Cape",
  "kimberley":"Northern Cape","upington":"Northern Cape","springbok":"Northern Cape","de aar":"Northern Cape","kuruman":"Northern Cape","namaqualand":"Northern Cape","calvinia":"Northern Cape","prieska":"Northern Cape","britstown":"Northern Cape",
  "mmabatho":"North West","rustenburg":"North West","potchefstroom":"North West","klerksdorp":"North West","mahikeng":"North West","zeerust":"North West","brits":"North West",
  "bloemfontein":"Free State","welkom":"Free State","kroonstad":"Free State","bethlehem":"Free State","phuthaditjhaba":"Free State","parys":"Free State","sasolburg":"Free State",
  "durban":"KwaZulu-Natal","pietermaritzburg":"KwaZulu-Natal","ulundi":"KwaZulu-Natal","richards bay":"KwaZulu-Natal","newcastle":"KwaZulu-Natal","empangeni":"KwaZulu-Natal","eshowe":"KwaZulu-Natal","ladysmith":"KwaZulu-Natal","zululand":"KwaZulu-Natal","drakensberg":"KwaZulu-Natal","berg":"KwaZulu-Natal",
  "johannesburg":"Gauteng","pretoria":"Gauteng","tshwane":"Gauteng","soweto":"Gauteng","ekurhuleni":"Gauteng","centurion":"Gauteng","midrand":"Gauteng","sandton":"Gauteng","krugersdorp":"Gauteng","benoni":"Gauteng","springs":"Gauteng","germiston":"Gauteng",
  "polokwane":"Limpopo","tzaneen":"Limpopo","thohoyandou":"Limpopo","bela-bela":"Limpopo","mokopane":"Limpopo","louis trichardt":"Limpopo","musina":"Limpopo","phalaborwa":"Limpopo","nylstroom":"Limpopo","thabazimbi":"Limpopo","warmbaths":"Limpopo",
  "nelspruit":"Mpumalanga","mbombela":"Mpumalanga","witbank":"Mpumalanga","emalahleni":"Mpumalanga","secunda":"Mpumalanga","lydenburg":"Mpumalanga","white river":"Mpumalanga","hazyview":"Mpumalanga","barberton":"Mpumalanga","pilgrim's rest":"Mpumalanga","sabie":"Mpumalanga",
  // Namibia — regions
  "namibia":"Namibia","na":"Namibia","nam":"Namibia",
  "khomas":"Namibia","windhoek":"Namibia",
  "erongo":"Namibia","swakopmund":"Namibia","walvis bay":"Namibia","walvisbay":"Namibia",
  "hardap":"Namibia","mariental":"Namibia",
  "karas":"Namibia","//karas":"Namibia","keetmanshoop":"Namibia","lüderitz":"Namibia","luderitz":"Namibia",
  "kavango":"Namibia","kavango east":"Namibia","kavango west":"Namibia","rundu":"Namibia",
  "kunene":"Namibia","opuwo":"Namibia","kaokoveld":"Namibia",
  "ohangwena":"Namibia","eenhana":"Namibia",
  "omaheke":"Namibia","gobabis":"Namibia",
  "omusati":"Namibia","outapi":"Namibia",
  "oshana":"Namibia","oshakati":"Namibia",
  "oshikoto":"Namibia","tsumeb":"Namibia","otavi":"Namibia","grootfontein":"Namibia",
  "otjozondjupa":"Namibia","otjiwarongo":"Namibia","okahandja":"Namibia",
  "sambesi":"Namibia","caprivi":"Namibia","katima mulilo":"Namibia","katima":"Namibia",
  "damaraland":"Namibia","namaland":"Namibia","ovamboland":"Namibia","hereroland":"Namibia",
  "kalahari":"Namibia",
  // Mozambique — provinces
  "mozambique":"Mozambique","mz":"Mozambique","mocambique":"Mozambique",
  "maputo":"Mozambique","maputo city":"Mozambique","cidade de maputo":"Mozambique",
  "gaza":"Mozambique","xai-xai":"Mozambique",
  "inhambane":"Mozambique","maxixe":"Mozambique",
  "sofala":"Mozambique","beira":"Mozambique",
  "manica":"Mozambique","chimoio":"Mozambique",
  "tete":"Mozambique","tete province":"Mozambique",
  "zambezia":"Mozambique","zambézia":"Mozambique","quelimane":"Mozambique",
  "nampula":"Mozambique","nampula province":"Mozambique",
  "niassa":"Mozambique","lichinga":"Mozambique",
  "cabo delgado":"Mozambique","pemba":"Mozambique",
  // Other SADC countries
  "botswana":"Botswana","bw":"Botswana","gaborone":"Botswana",
  "zimbabwe":"Zimbabwe","zw":"Zimbabwe","harare":"Zimbabwe","bulawayo":"Zimbabwe",
  "zambia":"Zambia","zm":"Zambia","lusaka":"Zambia",
  "malawi":"Malawi","mw":"Malawi","lilongwe":"Malawi",
  "tanzania":"Tanzania","tz":"Tanzania","dar es salaam":"Tanzania",
  "angola":"Angola","ao":"Angola","luanda":"Angola",
  "eswatini":"Eswatini","swaziland":"Eswatini","sz":"Eswatini","mbabane":"Eswatini",
  "lesotho":"Lesotho","ls":"Lesotho","maseru":"Lesotho",
  "south africa":"South Africa","za":"South Africa","rsa":"South Africa",
};

// Province-level substring matches for locality text (catches "near Grahamstown" etc.)
const PROVINCE_SUBSTRINGS = Object.entries(PROVINCE_ALIASES);

function normaliseProvince(raw) {
  if (!raw || raw === "—") return null;
  const lower = raw.toLowerCase().trim();
  // 1. Exact match
  const exact = PROVINCE_ALIASES[lower];
  if (exact) return exact;
  // 2. Substring match — check if the locality contains any known key
  for (const [key, val] of PROVINCE_SUBSTRINGS) {
    if (key.length >= 4 && lower.includes(key)) return val;
  }
  return null;
}

function parseRecord(r) {
  const imgs   = (r.media || []).filter(m => m.type === "StillImage").length;
  const hasImg = imgs > 0;
  const issues = r.issues || [];
  return {
    catNum:      r.catalogNumber || r.occurrenceID || String(r.gbifID || r.key || "—"),
    taxon:       r.scientificName || r.species || r.genus || "Unknown",
    family:      r.family || "—",
    collector:   r.recordedBy || "—",
    year:        r.year || null,
    locality:    r.stateProvince || r.locality || r.county || "—",
    country:     r.countryCode || r.country || "—",
    localityRaw: [r.stateProvince, r.locality, r.county, r.country, r.countryCode].filter(Boolean).join(" | "),
    province:    normaliseProvince([r.stateProvince, r.locality, r.county, r.country, r.countryCode].filter(Boolean).join(" | ")),
    institution: normaliseInstitution(r.institutionCode || r.collectionCode),
    hasImage:    hasImg, imageCount: imgs, issues, gbifKey: r.key,
    status:      hasImg ? "digitized" : issues.length ? "needs_review" : "pending",
    kingdom:     normaliseKingdom(r.kingdom),
    typeStatus:  normaliseTypeStatus(r.typeStatus),
    basisOfRecord: r.basisOfRecord || "UNKNOWN",
    hasCoords:   !!(r.decimalLatitude && r.decimalLongitude),
    lat:         r.decimalLatitude  || null,
    lng:         r.decimalLongitude || null,
    identifiedBy: r.identifiedBy || "—",
    taxonClass:  r["class"] || "—",
  };
}

// ─── GBIF scan engine ─────────────────────────────────────────────────────────
let _stopFlag = false;

function xhrGet(url, timeoutMs = 60000) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("GET", url, true);
    xhr.onload  = () => { if (xhr.status >= 200 && xhr.status < 300) { try { resolve(JSON.parse(xhr.responseText)); } catch(e) { reject(new Error("JSON parse error")); } } else { reject(new Error("HTTP " + xhr.status)); } };
    xhr.onerror = () => reject(new Error("Network error"));
    xhr.ontimeout = () => reject(new Error("Timeout"));
    xhr.timeout = timeoutMs;
    xhr.send();
  });
}

async function xhrGetWithRetry(url, retries = 3) {
  for (let i = 0; i < retries; i++) {
    try { return await xhrGet(url, 90000); }
    catch (err) { if (i === retries - 1) throw err; await new Promise(ok => setTimeout(ok, 2000 * (i + 1))); }
  }
}

function makeUrl(code, offset) {
  return PROXY_BASE + "/occurrence/search?country=" + code + "&basisOfRecord=PRESERVED_SPECIMEN&limit=" + PAGE_SIZE + "&offset=" + offset;
}

async function runScan(onCountryStart, onCountryProgress, onCountryDone, onBatch, onComplete) {
  _stopFlag = false;
  const acc = [];
  let lastFlush = 0;
  const flush = (force) => { if (force || acc.length - lastFlush >= 1000) { onBatch(acc.slice(), acc.length); lastFlush = acc.length; } };
  for (const { code } of SADC_COUNTRIES) {
    if (_stopFlag) break;
    onCountryStart(code);
    try {
      const d0 = await xhrGetWithRetry(makeUrl(code, 0));
      const total = d0.count || 0;
      (d0.results || []).forEach(r => acc.push(parseRecord(r)));
      onCountryProgress(code, Math.min(PAGE_SIZE, total), total);
      flush(false);
      let offset = PAGE_SIZE;
      while (offset < total && !_stopFlag) {
        const d = await xhrGetWithRetry(makeUrl(code, offset));
        (d.results || []).forEach(r => acc.push(parseRecord(r)));
        offset += PAGE_SIZE;
        onCountryProgress(code, Math.min(offset, total), total);
        flush(false);
        await new Promise(ok => setTimeout(ok, 80));
      }
      onCountryDone(code, _stopFlag ? "stopped" : "done", total);
    } catch (err) {
      onCountryDone(code, "error", 0);
    }
  }
  flush(true);
  onComplete(acc.length);
}

function stopScan() { _stopFlag = true; }

// ─── Sub-components ───────────────────────────────────────────────────────────

function StatCard({ icon, label, value, sub, accent }) {
  return (
    <div style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px", display:"flex", flexDirection:"column", gap:8, position:"relative", overflow:"hidden" }}
      onMouseEnter={e=>e.currentTarget.style.borderColor=accent+"66"}
      onMouseLeave={e=>e.currentTarget.style.borderColor="rgba(255,255,255,0.08)"}
    >
      <div style={{ fontSize:22 }}>{icon}</div>
      <div style={{ fontSize:28, fontWeight:700, color:accent, fontFamily:"'Roboto',sans-serif", letterSpacing:"-0.5px" }}>{value}</div>
      <div style={{ fontSize:13, color:"rgba(255,255,255,0.5)", fontFamily:"'Roboto Mono',monospace", textTransform:"uppercase", letterSpacing:"0.08em" }}>{label}</div>
      {sub && <div style={{ fontSize:12, color:"rgba(255,255,255,0.35)" }}>{sub}</div>}
      <div style={{ position:"absolute", top:0, right:0, width:60, height:60, background:accent+"10", borderRadius:"0 12px 0 60px" }} />
    </div>
  );
}

function Bar({ value, max, color, height=8 }) {
  const w = Math.min(100, pct(value, max));
  return (
    <div style={{ background:"rgba(255,255,255,0.08)", borderRadius:99, height, overflow:"hidden" }}>
      <div style={{ width:`${w}%`, height:"100%", background:color, borderRadius:99, transition:"width 0.5s ease" }} />
    </div>
  );
}

function StatusBadge({ status }) {
  const m = { digitized:{c:"#64b67a",l:"Digitized"}, pending:{c:"#f19b41",l:"Pending"}, needs_review:{c:"#e05a2b",l:"Review"} };
  const s = m[status] || m.pending;
  return <span style={{ background:s.c+"22", color:s.c, border:`1px solid ${s.c}44`, borderRadius:99, padding:"2px 10px", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>{s.l}</span>;
}

function ImgCell({ hasImage, count }) {
  return hasImage
    ? <span style={{ color:"#64b67a", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>✓ {count}</span>
    : <span style={{ color:"#e05a2b", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>✗</span>;
}

function CountryPill({ code, name, status, fetched, total }) {
  const COL = { queued:"rgba(255,255,255,0.2)", loading:"#f19b41", done:"#64b67a", error:"#e05a2b", stopped:"#8275ab" };
  const ICO = { queued:"·", loading:"⟳", done:"✓", error:"✗", stopped:"■" };
  const c   = COL[status] || COL.queued;
  return (
    <div style={{ background:c+"18", border:`1px solid ${c}44`, borderRadius:8, padding:"6px 12px", fontSize:11, fontFamily:"'Roboto Mono',monospace", display:"flex", flexDirection:"column", gap:3, minWidth:110 }}>
      <div style={{ display:"flex", gap:6, alignItems:"center", color:c }}>
        <span style={{ animation:status==="loading"?"spin 1s linear infinite":"none", display:"inline-block" }}>{ICO[status]||"·"}</span>
        <strong>{code}</strong>
        <span style={{ color:"rgba(255,255,255,0.45)", fontWeight:400 }}>{name}</span>
      </div>
      {total > 0 && <div style={{ fontSize:10, color:"rgba(255,255,255,0.35)" }}>{fmt(fetched)} / {fmt(total)} ({pct(fetched,total)}%)</div>}
    </div>
  );
}

// ─── CSV Loading Screen ───────────────────────────────────────────────────────

const LOADING_FACTS = [
  "GBIF holds over 2.5 billion occurrence records from institutions worldwide.",
  "The first herbarium sheets date back to the 16th century — digitization preserves centuries of knowledge.",
  "South Africa hosts over 20,000 plant species — about 10% of the world's total flora.",
  "Type specimens are the original reference specimens used when a species was first described.",
  "Less than 30% of natural history collections globally have been digitized.",
  "The Karoo is one of the world's most biodiverse arid regions, with over 6,000 plant species.",
  "Georeferencing assigns coordinates to historical locality descriptions, unlocking map visualisation.",
  "The Cape Floristic Region is one of only 6 floral kingdoms on Earth and a global biodiversity hotspot.",
  "SABONET has been coordinating southern African botanical network data since the 1990s.",
  "Digitization allows specimens collected over 200 years ago to be discovered by researchers globally.",
  "Madagascar has over 12,000 endemic plant species found nowhere else on Earth.",
  "iNaturalist observations now outnumber museum specimen records in GBIF by a factor of 4.",
  "Herbarium specimens can reveal how plant distributions have shifted due to climate change.",
  "DNA can be extracted from herbarium specimens up to 200 years old for genomic studies.",
];

function CSVLoadingScreen({ filename, loaded, total, records, counting }) {
  const [factIdx, setFactIdx] = useState(0);
  const [factVisible, setFactVisible] = useState(true);
  const safeRecords = records || [];

  useEffect(() => {
    const interval = setInterval(() => {
      setFactVisible(false);
      setTimeout(() => { setFactIdx(i => (i + 1) % LOADING_FACTS.length); setFactVisible(true); }, 400);
    }, 5000);
    return () => clearInterval(interval);
  }, []);

  const pctDone   = counting ? 0 : total > 0 ? Math.min(99, Math.round((loaded / total) * 100)) : 0;
  const withImg   = safeRecords.filter(r=>r.hasImage).length;
  const digitized = safeRecords.filter(r=>r.status==="digitized").length;
  const kingdoms  = [...new Set(safeRecords.map(r=>r.kingdom).filter(Boolean))];

  return (
    <div style={{ marginBottom:24 }}>
      <div style={{ background:"linear-gradient(135deg,rgba(167,139,250,0.08),rgba(96,165,250,0.05))", border:"1px solid rgba(167,139,250,0.25)", borderRadius:16, padding:"32px 40px", marginBottom:16 }}>
        <div style={{ display:"flex", alignItems:"center", gap:16, marginBottom:24 }}>
          <div style={{ width:44, height:44, background:"linear-gradient(135deg,#8275ab,#8275ab)", borderRadius:12, display:"flex", alignItems:"center", justifyContent:"center", fontSize:22, flexShrink:0 }}>📂</div>
          <div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:17 }}>Loading {filename}</div>
            <div style={{ fontSize:12, color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace", marginTop:3 }}>{counting ? "Counting records…" : "Streaming records — dashboard updates live as data loads"}</div>
          </div>
          <div style={{ marginLeft:"auto", textAlign:"right" }}>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:36, color:"#8275ab", letterSpacing:"-1px" }}>{counting ? "…" : `${pctDone}%`}</div>
            <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)" }}>{fmt(loaded)} / {fmt(total)}</div>
          </div>
        </div>
        <div style={{ background:"rgba(255,255,255,0.08)", borderRadius:99, height:8, overflow:"hidden", marginBottom:24 }}>
          <div style={{ width:`${pctDone}%`, height:"100%", background:"linear-gradient(90deg,#8275ab,#8275ab)", borderRadius:99, transition:"width 0.8s ease" }} />
        </div>
        {loaded > 0 && (
          <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:12, marginBottom:24 }}>
            {[
              { icon:"📋", label:"Parsed so far",  val:fmt(loaded),        color:"#8275ab" },
              { icon:"🖼️", label:"With images",    val:fmt(withImg),       color:"#64b67a" },
              { icon:"✅", label:"Digitized",       val:fmt(digitized),     color:"#8275ab" },
              { icon:"🧬", label:"Kingdoms found", val:kingdoms.length||"—", color:"#f19b41" },
            ].map(({ icon, label, val, color }) => (
              <div key={label} style={{ background:"rgba(255,255,255,0.04)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:10, padding:"14px 16px", textAlign:"center" }}>
                <div style={{ fontSize:18, marginBottom:6 }}>{icon}</div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:20, color }}>{val}</div>
                <div style={{ fontSize:11, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", textTransform:"uppercase", letterSpacing:"0.06em", marginTop:3 }}>{label}</div>
              </div>
            ))}
          </div>
        )}
        <div style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:10, padding:"16px 20px", opacity:factVisible?1:0, transition:"opacity 0.4s ease" }}>
          <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#8275ab", textTransform:"uppercase", letterSpacing:"0.1em", marginBottom:8 }}>💡 Did you know?</div>
          <div style={{ fontSize:13, color:"rgba(255,255,255,0.65)", lineHeight:1.7 }}>{LOADING_FACTS[factIdx]}</div>
        </div>
      </div>
    </div>
  );
}

// ─── Cache Restore Screen ─────────────────────────────────────────────────────
function CacheRestoreScreen({ loaded, total, chunk, chunks }) {
  const pct = total > 0 ? Math.min(99, Math.round((loaded / total) * 100)) : (chunks > 0 ? Math.round((chunk / chunks) * 100) : 0);
  const dots = ["⠋","⠙","⠹","⠸","⠼","⠴","⠦","⠧","⠇","⠏"];
  const [dotIdx, setDotIdx] = useState(0);
  useEffect(() => {
    const t = setInterval(() => setDotIdx(i => (i + 1) % dots.length), 80);
    return () => clearInterval(t);
  }, []);

  return (
    <div style={{
      position: "fixed", inset: 0, zIndex: 9999,
      background: "linear-gradient(135deg, #0d1a12 0%, #0f1a14 100%)",
      display: "flex", alignItems: "center", justifyContent: "center",
      fontFamily: "'Roboto',sans-serif",
    }}>
      {/* Subtle animated background rings */}
      <div style={{ position:"absolute", inset:0, overflow:"hidden", pointerEvents:"none" }}>
        {[320,520,720].map((size, i) => (
          <div key={i} style={{
            position:"absolute", top:"50%", left:"50%",
            width: size, height: size,
            borderRadius: "50%",
            border: "1px solid rgba(167,139,250,0.06)",
            transform: "translate(-50%,-50%)",
            animation: `pulse ${2.5 + i * 0.7}s ease-in-out infinite`,
          }} />
        ))}
      </div>

      <div style={{ position:"relative", textAlign:"center", maxWidth:480, padding:"0 24px" }}>
        {/* Icon */}
        <div style={{
          width: 72, height: 72, borderRadius: 20,
          background: "linear-gradient(135deg, rgba(167,139,250,0.15), rgba(96,165,250,0.1))",
          border: "1px solid rgba(167,139,250,0.3)",
          display: "flex", alignItems: "center", justifyContent: "center",
          fontSize: 32, margin: "0 auto 28px",
          boxShadow: "0 0 40px rgba(167,139,250,0.15)",
        }}>🗄️</div>

        {/* Spinner + title */}
        <div style={{ display:"flex", alignItems:"center", justifyContent:"center", gap:10, marginBottom:10 }}>
          <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:18, color:"#8275ab" }}>{dots[dotIdx]}</span>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:22, color:"#f9fbfa" }}>
            Restoring session
          </div>
        </div>
        <div style={{ fontSize:13, color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace", marginBottom:32 }}>
          Loading cached records from local storage — no re-upload needed
        </div>

        {/* Progress bar */}
        <div style={{ background:"rgba(255,255,255,0.07)", borderRadius:99, height:6, overflow:"hidden", marginBottom:14 }}>
          <div style={{
            width: `${pct}%`, height:"100%",
            background: "linear-gradient(90deg, #8275ab, #8275ab)",
            borderRadius: 99,
            transition: "width 0.3s ease",
            boxShadow: "0 0 12px rgba(167,139,250,0.5)",
          }} />
        </div>

        {/* Stats row */}
        <div style={{ display:"flex", justifyContent:"center", gap:28, fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
          <span style={{ color:"#8275ab", fontWeight:700, fontSize:15 }}>{pct}%</span>
          <span style={{ color:"rgba(255,255,255,0.35)" }}>
            {total > 0 ? `${fmt(loaded)} / ${fmt(total)} records` : `chunk ${chunk} / ${chunks}`}
          </span>
          {chunks > 0 && (
            <span style={{ color:"rgba(255,255,255,0.2)" }}>{chunks} blocks</span>
          )}
        </div>
      </div>
    </div>
  );
}
// ─────────────────────────────────────────────────────────────────────────────

// ─── Families by Kingdom ──────────────────────────────────────────────────────


const KINGDOM_COLORS = { Plantae:"#64b67a", Animalia:"#8275ab", Fungi:"#f19b41", Chromista:"#8275ab", "Bacteria/Archaea":"#e05a2b", Other:"#787a7c" };
const KINGDOM_ICONS  = { Plantae:"🌿", Animalia:"🐾", Fungi:"🍄", Chromista:"🔬", "Bacteria/Archaea":"🧫", Other:"❓" };

function FamiliesByKingdom({ records }) {
  const [activeKingdom, setActiveKingdom] = useState(null);
  const safeRecords = records || [];

  const byKingdom = {};
  safeRecords.forEach(r => {
    const k = r.kingdom || "Other";
    if (!byKingdom[k]) byKingdom[k] = {};
    const f = r.family || "Unknown";
    if (!byKingdom[k][f]) byKingdom[k][f] = { name:f, total:0, withImage:0 };
    byKingdom[k][f].total++;
    if (r.hasImage) byKingdom[k][f].withImage++;
  });

  const kingdoms = Object.keys(byKingdom).sort((a,b) => {
    const order = ["Plantae","Animalia","Fungi","Chromista","Bacteria/Archaea","Other"];
    return (order.indexOf(a) ?? 99) - (order.indexOf(b) ?? 99);
  });

  const selected = activeKingdom || kingdoms[0];
  const families = selected && byKingdom[selected]
    ? Object.values(byKingdom[selected]).sort((a,b)=>b.total-a.total).slice(0,10)
    : [];
  const col = KINGDOM_COLORS[selected] || "#94a3b8";

  return (
    <div style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"24px" }}>
      <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:15, marginBottom:4 }}>Top Families by Kingdom</div>
      <div style={{ fontSize:12, color:"rgba(255,255,255,0.35)", marginBottom:16 }}>Top 10 families · image coverage shown</div>
      <div style={{ display:"flex", gap:8, marginBottom:24, flexWrap:"wrap" }}>
        {kingdoms.map(k => {
          const total = Object.values(byKingdom[k]).reduce((s,f)=>s+f.total,0);
          const isActive = (activeKingdom || kingdoms[0]) === k;
          const kCol = KINGDOM_COLORS[k] || "#94a3b8";
          return (
            <button type="button" key={k} onClick={() => setActiveKingdom(k)} style={{ background:isActive?kCol+"22":"rgba(255,255,255,0.04)", border:`1px solid ${isActive?kCol+"66":"rgba(255,255,255,0.1)"}`, color:isActive?kCol:"rgba(255,255,255,0.45)", borderRadius:8, padding:"6px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace", display:"flex", alignItems:"center", gap:6 }}>
              <span>{KINGDOM_ICONS[k]||"•"}</span><span>{k}</span><span style={{ opacity:0.55 }}>({fmt(total)})</span>
            </button>
          );
        })}
      </div>
      <div style={{ display:"flex", flexDirection:"column", gap:12 }}>
        {families.map((f,i) => (
          <div key={f.name} style={{ display:"flex", alignItems:"center", gap:12 }}>
            <div style={{ width:20, fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textAlign:"right" }}>{i+1}</div>
            <div style={{ width:180, fontSize:13, fontStyle:"italic", color:"rgba(255,255,255,0.85)", whiteSpace:"nowrap", overflow:"hidden", textOverflow:"ellipsis" }}>{f.name}</div>
            <div style={{ flex:1 }}><Bar value={f.withImage} max={f.total} color={col} height={6} /></div>
            <div style={{ width:180, flexShrink:0, textAlign:"right", fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", whiteSpace:"nowrap" }}>{fmt(f.total)} rec · {pct(f.withImage,f.total)}% img</div>
          </div>
        ))}
      </div>
    </div>
  );
}

// ─── SADC institution codes — these physically hold specimens ────────────────
const SADC_INST_CODES = new Set([
  "SANBI","NBG","GRA","PRE","NBGPRET","SAM","BOL","NH","TM","TMSA",
  "NMB","NMSA","AMG","AMGS","BP","RC","PPRI","ARC","SAMC","SAIAB",
  "BULB","BNHM","ZIM","MAL","MOZ","NAM","BOT","ZAM","TAN","ANG",
]);

const INST_FULL_NAME = {
  SANBI:"South African National Biodiversity Institute",
  NBG:"National Botanical Garden",
  GRA:"Compton Herbarium",
  PRE:"H.G.W.J. Schweickerdt Herbarium",
  NBGPRET:"National Botanical Garden Pretoria",
  SAM:"Iziko South African Museum",
  BOL:"Bolus Herbarium, UCT",
  NH:"Bews Herbarium, UKZN",
  TM:"Ditsong National Museum of Natural History",
  TMSA:"Ditsong National Museum of Natural History",
  NMB:"Albany Museum",
  NMSA:"KwaZulu-Natal Museum",
  AMG:"Amathole Museum",
  AMGS:"Amathole Museum",
  BP:"Bernard Price Institute",
  RC:"Rupert Museum",
  PPRI:"Plant Protection Research Institute",
  ARC:"Agricultural Research Council",
  SAMC:"South African Museum Collections",
  SAIAB:"South African Institute for Aquatic Biodiversity",
  BULB:"Bulawayo Natural History Museum",
  BNHM:"Botanical & Natural History Museum Madagascar",
  ZIM:"Zimbabwe Herbarium",
  MAL:"Malawi National Herbarium",
  MOZ:"Mozambique National Herbarium",
  NAM:"National Herbarium of Namibia",
  BOT:"Botswana National Herbarium",
  ZAM:"Zambia National Herbarium",
  TAN:"Herbarium Universitatis Conimbrigensis",
  ANG:"Angola National Herbarium",
  K:"Royal Botanic Gardens, Kew",
  BM:"Natural History Museum, London",
  E:"Royal Botanic Garden Edinburgh",
  P:"Muséum National d'Histoire Naturelle, Paris",
  B:"Botanischer Garten und Botanisches Museum Berlin",
  M:"Botanische Staatssammlung München",
  MO:"Missouri Botanical Garden",
  NY:"New York Botanical Garden",
  US:"Smithsonian Institution",
  L:"Naturalis Biodiversity Center",
  WAG:"Wageningen University Herbarium",
  BR:"Meise Botanic Garden",
  S:"Swedish Museum of Natural History",
  C:"Natural History Museum of Denmark",
  Z:"University of Zurich Herbarium",
  COI:"University of Coimbra Herbarium",
  EA:"East African Herbarium, Nairobi",
};


const INST_HOME_COUNTRY = {
  // South Africa
  SANBI:"South Africa", NBG:"South Africa", GRA:"South Africa", PRE:"South Africa",
  NBGPRET:"South Africa", SAM:"South Africa", BOL:"South Africa", NH:"South Africa",
  TM:"South Africa", TMSA:"South Africa", NMB:"South Africa", NMSA:"South Africa",
  AMG:"South Africa", AMGS:"South Africa", BP:"South Africa", RC:"South Africa",
  PPRI:"South Africa", ARC:"South Africa", SAMC:"South Africa", SAIAB:"South Africa",
  // Zimbabwe
  BULB:"Zimbabwe", ZIM:"Zimbabwe",
  // Botswana
  BOT:"Botswana",
  // Zambia
  ZAM:"Zambia",
  // Mozambique
  MOZ:"Mozambique", LMA:"Mozambique",
  // Malawi
  MAL:"Malawi", MIKU:"Malawi",
  // Namibia
  NAM:"Namibia", NBRI:"Namibia", WIND:"Namibia",
  // Angola
  ANG:"Angola", LUANDA:"Angola",
  // Tanzania
  TAN:"Tanzania", DSM:"Tanzania", UDSM:"Tanzania",
  // Madagascar
  BNHM:"Madagascar", PBZT:"Madagascar",
  // Kenya
  EA:"Kenya", NAIROBI:"Kenya",
  // DR Congo
  KINSHASA:"DR Congo", BRLU:"Belgium",
  // International / Europe
  K:"United Kingdom", BM:"United Kingdom", E:"United Kingdom",
  P:"France", MPU:"France", LISC:"Portugal", COI:"Portugal", LISU:"Portugal",
  B:"Germany", M:"Germany", FR:"Germany",
  MO:"United States", NY:"United States", US:"United States", F:"United States",
  L:"Netherlands", WAG:"Netherlands",
  BR:"Belgium", GENT:"Belgium",
  S:"Sweden", UPS:"Sweden",
  C:"Denmark",
  Z:"Switzerland", ZT:"Switzerland",
  MA:"Spain", FI:"Italy",
  MEL:"Australia", CANB:"Australia", AD:"Australia",
};


function CountryGroup({ country, insts, onOpen, open, onToggle }) {
  const cTotal  = insts.reduce((s,i) => s + i.total, 0);
  const cImaged = insts.reduce((s,i) => s + i.withImage, 0);
  return (
    <div style={{ border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, overflow:"hidden" }}>
      {/* Header — click to toggle */}
      <div onClick={onToggle} style={{ display:"flex", alignItems:"center", gap:14, padding:"14px 20px", cursor:"pointer", background:"rgba(255,255,255,0.03)", transition:"background 0.15s" }}
        onMouseEnter={e => e.currentTarget.style.background = "rgba(255,255,255,0.06)"}
        onMouseLeave={e => e.currentTarget.style.background = "rgba(255,255,255,0.03)"}
      >
        <div style={{ fontSize:14, color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace", transition:"transform 0.2s", transform: open ? "rotate(90deg)" : "rotate(0deg)" }}>▶</div>
        <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:16 }}>{country}</div>
        <div style={{ flex:1, height:1, background:"rgba(255,255,255,0.07)" }} />
        <div style={{ display:"flex", gap:16, fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)" }}>
          <span>{insts.length} institution{insts.length !== 1 ? "s" : ""}</span>
          <span>{fmt(cTotal)} records</span>
          <span style={{ color:"#64b67a" }}>{pct(cImaged, cTotal)}% imaged</span>
        </div>
      </div>
      {/* Cards — collapsible */}
      {open && (
        <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:16, padding:"16px 20px 20px" }}>
          {insts.map((inst, i) => (
            <InstCard key={inst.code} inst={inst} rank={i+1} onOpen={() => onOpen(inst.code)} />
          ))}
        </div>
      )}
    </div>
  );
}

function InstCard({ inst, rank, onOpen }) {
  const p = pct(inst.withImage, inst.total);
  const col = inst.color;
  return (
    <div
      onClick={onOpen}
      style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"22px 24px", cursor:"pointer", transition:"border-color 0.15s, transform 0.15s" }}
      onMouseEnter={e=>{ e.currentTarget.style.borderColor=col+"88"; e.currentTarget.style.transform="translateY(-2px)"; }}
      onMouseLeave={e=>{ e.currentTarget.style.borderColor="rgba(255,255,255,0.08)"; e.currentTarget.style.transform="none"; }}
    >
      <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", marginBottom:14 }}>
        <div style={{ display:"flex", alignItems:"center", gap:10 }}>
          <div style={{ width:28, height:28, borderRadius:7, background:col+"22", border:`1px solid ${col}44`, display:"flex", alignItems:"center", justifyContent:"center", fontSize:11, fontFamily:"'Roboto Mono',monospace", color:col, fontWeight:700 }}>{rank}</div>
          <div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:15 }}>{inst.code}</div>
            {INST_FULL_NAME[inst.code] && <div style={{ fontSize:11, color:"rgba(255,255,255,0.4)", marginTop:2, lineHeight:1.4 }}>{INST_FULL_NAME[inst.code]}</div>}
            {SADC_INST_CODES.has(inst.code) && <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#64b67a", marginTop:3 }}>● SADC HOLDER</div>}
          </div>
        </div>
        <div style={{ textAlign:"right" }}>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:28, color:col, letterSpacing:"-1px", lineHeight:1 }}>{p}%</div>
          <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginTop:2 }}>imaged</div>
        </div>
      </div>
      <Bar value={inst.withImage} max={inst.total} color={col} height={6} />
      <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:8, marginTop:14 }}>
        {[["Total", fmt(inst.total), "rgba(255,255,255,0.7)"], ["Imaged", fmt(inst.withImage), "#64b67a"], ["Missing", fmt(inst.total - inst.withImage), "#e05a2b"]].map(([label, val, color]) => (
          <div key={label} style={{ background:"rgba(255,255,255,0.03)", borderRadius:7, padding:"8px 10px", textAlign:"center" }}>
            <div style={{ fontSize:14, fontWeight:700, fontFamily:"'Roboto',sans-serif", color }}>{val}</div>
            <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.06em", marginTop:2 }}>{label}</div>
          </div>
        ))}
      </div>
      {(inst.typeCount > 0 || inst.countries?.length > 0) && (
        <div style={{ marginTop:12, display:"flex", gap:8, flexWrap:"wrap" }}>
          {inst.typeCount > 0 && <span style={{ background:"rgba(251,113,133,0.12)", border:"1px solid rgba(251,113,133,0.3)", color:"#e05a2b", borderRadius:6, padding:"3px 10px", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>🏷️ {fmt(inst.typeCount)} types</span>}
          {inst.countries?.slice(0, 4).map(c => <span key={c} style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", color:"rgba(255,255,255,0.45)", borderRadius:6, padding:"3px 10px", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>{c}</span>)}
          {inst.countries?.length > 4 && <span style={{ color:"rgba(255,255,255,0.25)", fontSize:11, fontFamily:"'Roboto Mono',monospace", padding:"3px 6px" }}>+{inst.countries.length - 4} more</span>}
        </div>
      )}
      <div style={{ marginTop:14, fontSize:11, fontFamily:"'Roboto Mono',monospace", color:col, opacity:0.6, textAlign:"center", letterSpacing:"0.06em" }}>→ view records</div>
    </div>
  );
}

function InstDetailPage({ instCode, instMap, records, onBack }) {
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState("all");
  const [kingdom, setKingdom] = useState("all");
  const [selectedRecord, setSelectedRecord] = useState(null);
  const inst = instMap[instCode];
  if (!inst) return null;
  const col = inst.color;
  const subset = records.filter(r => r.institution === instCode);
  const filtered = subset.filter(r => {
    const ms = !search || r.catNum.toLowerCase().includes(search.toLowerCase()) || r.taxon.toLowerCase().includes(search.toLowerCase()) || r.family.toLowerCase().includes(search.toLowerCase());
    return ms && (status === "all" || r.status === status) && (kingdom === "all" || r.kingdom === kingdom);
  });
  const imgPct   = inst.total > 0 ? (inst.withImage / inst.total) * 100 : 0;
  const noCoords = subset.filter(r => !r.hasCoords).length;
  const instSuggestions = [
    imgPct < 30  && { tag:"CRITICAL", color:"#e05a2b", text:`Only ${pct(inst.withImage,inst.total)}% of ${fmt(inst.total)} records are imaged — urgent digitisation sprint recommended.` },
    imgPct < 60 && imgPct >= 30 && { tag:"HIGH", color:"#f19b41", text:`${pct(inst.withImage,inst.total)}% image coverage — a targeted imaging campaign could close this gap.` },
    (inst.typeCount||0) > 0 && (inst.withImage / Math.max(inst.typeCount,1)) < 0.5 && { tag:"HIGH", color:"#f19b41", text:`${fmt(inst.typeCount)} type specimen${inst.typeCount>1?"s":""} in collection — types are irreplaceable and should be prioritised for imaging.` },
    noCoords > 0 && { tag:"MED", color:"#8275ab", text:`${fmt(noCoords)} records (${pct(noCoords,inst.total)}%) lack coordinates — retroactive georeferencing would improve discoverability.` },
    imgPct >= 80 && { tag:"GOOD", color:"#64b67a", text:`Strong image coverage at ${pct(inst.withImage,inst.total)}% — consider sharing imaging workflow as a model for other institutions.` },
  ].filter(Boolean);
  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      <button type="button" onClick={onBack} style={{ background:"rgba(255,255,255,0.06)", border:"1px solid rgba(255,255,255,0.12)", color:"rgba(255,255,255,0.6)", borderRadius:8, padding:"7px 16px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace", marginBottom:24 }}>
        ← Back to Institutions
      </button>
      <div style={{ background:`linear-gradient(135deg,${col}12,rgba(255,255,255,0.02))`, border:`1px solid ${col}33`, borderRadius:16, padding:"32px 40px", marginBottom:24 }}>
        <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", flexWrap:"wrap", gap:20 }}>
          <div>
            <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:col, textTransform:"uppercase", letterSpacing:"0.1em", marginBottom:8 }}>{SADC_INST_CODES.has(instCode) ? "● SADC Institution" : "Institution"}</div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:40, color:"#f9fbfa", letterSpacing:"-1px", lineHeight:1 }}>{instCode}</div>
            {INST_FULL_NAME[instCode] && <div style={{ fontSize:14, color:"rgba(255,255,255,0.55)", marginTop:6 }}>{INST_FULL_NAME[instCode]}</div>}
            <div style={{ fontSize:13, color:"rgba(255,255,255,0.4)", marginTop:8 }}>Specimens from: {inst.countries?.join(", ") || "—"}</div>
          </div>
          <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:20 }}>
            {[["Total", fmt(inst.total), "rgba(255,255,255,0.8)"], ["Imaged", `${pct(inst.withImage, inst.total)}%`, "#64b67a"], ["Missing", fmt(inst.total - inst.withImage), "#e05a2b"], ["Types", fmt(inst.typeCount || 0), "#f19b41"]].map(([label, val, color]) => (
              <div key={label} style={{ textAlign:"center" }}>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:24, color }}>{val}</div>
                <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.06em", marginTop:4 }}>{label}</div>
              </div>
            ))}
          </div>
        </div>
        <div style={{ marginTop:20 }}><Bar value={inst.withImage} max={inst.total} color={col} height={8} /></div>
      </div>

      <div style={{ marginBottom:20 }}>
        {(() => {
          const instRecords = records.filter(r => r.institution === instCode && (kingdom === "all" || r.kingdom === kingdom));
          const provCounts = {};
          instRecords.forEach(r => {
            const p = r.province;
            if (!p) return;
            if (!provCounts[p]) provCounts[p] = { total:0, withImage:0 };
            provCounts[p].total++;
            if (r.hasImage) provCounts[p].withImage++;
          });
          const entries = Object.entries(provCounts).sort((a,b) => b[1].total - a[1].total);
          if (entries.length === 0) return null;
          const maxProv = entries[0][1].total;
          return (
            <div style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px" }}>
              <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:4 }}>Province Distribution</div>
              <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginBottom:16 }}>Records by province — green = imaged</div>
              <div style={{ display:"flex", flexDirection:"column", gap:12 }}>
                {entries.map(([p, v]) => (
                  <div key={p} style={{ display:"flex", alignItems:"center", gap:12 }}>
                    <div style={{ width:160, fontSize:13, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.75)", flexShrink:0, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }}>{p}</div>
                    <div style={{ flex:1, position:"relative" }}>
                      <Bar value={v.total} max={maxProv} color="rgba(96,165,250,0.25)" height={6} />
                      <div style={{ position:"absolute", top:0, left:0, height:"100%", width:`${(v.withImage/maxProv)*100}%`, background:"#64b67a", opacity:0.7, borderRadius:99, transition:"width 0.5s ease" }} />
                    </div>
                    <div style={{ width:120, fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textAlign:"right", flexShrink:0, whiteSpace:"nowrap" }}>
                      {fmt(v.total)} · <span style={{ color:"#64b67a" }}>{v.total>0?((v.withImage/v.total)*100).toFixed(0):0}%</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          );
        })()}
      </div>

      {/* ── Kingdom composition ── */}
      {(() => {
        const kingdomMap = {};
        subset.forEach(r => {
          const k = r.kingdom || "Other";
          if (!kingdomMap[k]) kingdomMap[k] = { total:0, withImage:0 };
          kingdomMap[k].total++;
          if (r.hasImage) kingdomMap[k].withImage++;
        });
        const kingdoms = Object.entries(kingdomMap).sort((a,b) => b[1].total - a[1].total);
        const kColors = { Plantae:"#64b67a", Animalia:"#8275ab", Fungi:"#f19b41", Chromista:"#8275ab", "Bacteria/Archaea":"#e05a2b", Other:"#787a7c" };
        const total = subset.length;
        return (
          <div style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px", marginBottom:20 }}>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:16 }}>Kingdom Composition</div>
            {/* Stacked bar — segments clickable */}
            <div style={{ display:"flex", height:28, borderRadius:8, overflow:"hidden", marginBottom:16, gap:2 }}>
              {kingdoms.map(([k, v]) => {
                const w = pct(v.total, total);
                const c = kColors[k] || "#94a3b8";
                const isActive = kingdom === k;
                return (
                  <div key={k} onClick={() => setKingdom(isActive ? "all" : k)} title={`${k}: ${fmt(v.total)} (${w}%) — click to filter`}
                    style={{ width:`${w}%`, background:c, transition:"width 0.5s ease, opacity 0.2s", minWidth: w > 0 ? 2 : 0, cursor:"pointer", opacity: kingdom !== "all" && !isActive ? 0.35 : 1 }} />
                );
              })}
            </div>
            {/* Legend rows — clickable to filter */}
            <div style={{ display:"flex", flexDirection:"column", gap:8 }}>
              {kingdoms.map(([k, v]) => {
                const c = kColors[k] || "#94a3b8";
                const isActive = kingdom === k;
                return (
                  <div key={k} onClick={() => setKingdom(isActive ? "all" : k)}
                    style={{ display:"flex", alignItems:"center", gap:10, cursor:"pointer", borderRadius:8, padding:"6px 8px", background:isActive?c+"18":"transparent", border:`1px solid ${isActive?c+"66":"transparent"}`, transition:"all 0.15s" }}
                    onMouseEnter={e => { if(!isActive) e.currentTarget.style.background="rgba(255,255,255,0.04)"; }}
                    onMouseLeave={e => { if(!isActive) e.currentTarget.style.background="transparent"; }}
                  >
                    <div style={{ width:10, height:10, borderRadius:3, background:c, flexShrink:0 }} />
                    <div style={{ width:140, fontSize:13, color: isActive ? c : "rgba(255,255,255,0.8)", fontWeight: isActive ? 600 : 400 }}>{k}</div>
                    <div style={{ flex:1 }}><Bar value={v.withImage} max={v.total} color={c} height={5} /></div>
                    <div style={{ width:180, textAlign:"right", fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", display:"flex", gap:12, justifyContent:"flex-end" }}>
                      <span>{fmt(v.total)} records</span>
                      <span style={{ color:c }}>{pct(v.withImage, v.total)}% imaged</span>
                    </div>
                    {isActive && <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:c, marginLeft:4 }}>✕</div>}
                  </div>
                );
              })}
            </div>
          </div>
        );
      })()}
      {instSuggestions.length > 0 && (
        <div style={{ background:"rgba(167,139,250,0.04)", border:"1px solid rgba(167,139,250,0.15)", borderRadius:12, padding:"18px 22px", marginBottom:20 }}>
          <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(167,139,250,0.7)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:12 }}>💡 Collection Insights</div>
          <div style={{ display:"flex", flexDirection:"column", gap:9 }}>
            {instSuggestions.map((s,i) => (
              <div key={i} style={{ display:"flex", gap:12, alignItems:"flex-start" }}>
                <span style={{ background:s.color+"22", color:s.color, border:`1px solid ${s.color}44`, borderRadius:6, padding:"2px 8px", fontSize:10, fontFamily:"'Roboto Mono',monospace", whiteSpace:"nowrap", marginTop:1, flexShrink:0 }}>{s.tag}</span>
                <span style={{ fontSize:13, color:"rgba(255,255,255,0.65)", lineHeight:1.6 }}>{s.text}</span>
              </div>
            ))}
          </div>
        </div>
      )}
      <div style={{ display:"flex", gap:10, marginBottom:16, flexWrap:"wrap", alignItems:"center" }}>
        <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search taxon, family or catalogue no…"
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, padding:"9px 16px", color:"#f9fbfa", fontSize:13, fontFamily:"'Roboto Mono',monospace", width:300 }} />
        <div style={{ display:"flex", gap:6 }}>
          {[["all","All"],["digitized","Digitized"],["pending","Pending"],["needs_review","Review"]].map(([v,l]) => (
            <button type="button" key={v} onClick={() => setStatus(v)} style={{ background:status===v?col+"22":"rgba(255,255,255,0.04)", border:`1px solid ${status===v?col+"66":"rgba(255,255,255,0.08)"}`, color:status===v?col:"rgba(255,255,255,0.4)", borderRadius:7, padding:"7px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>{l}</button>
          ))}
        </div>
        <span style={{ marginLeft:"auto", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
          {fmt(filtered.length)} of {fmt(subset.length)} shown
          {kingdom !== "all" && <span style={{ color: {Plantae:"#64b67a",Animalia:"#8275ab",Fungi:"#f19b41",Chromista:"#8275ab","Bacteria/Archaea":"#e05a2b",Other:"#787a7c"}[kingdom]||"#94a3b8", marginLeft:8 }}>· {kingdom} only</span>}
        </span>
      </div>
      <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, overflow:"hidden" }}>
        <div style={{ display:"grid", gridTemplateColumns:"1.2fr 2.2fr 1.2fr 1fr 0.8fr 0.6fr 0.9fr", padding:"11px 20px", borderBottom:"1px solid rgba(255,255,255,0.07)", fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em" }}>
          {["Cat. No.","Taxon","Kingdom","Locality","Year","Imgs","Status"].map(h => <div key={h}>{h}</div>)}
        </div>
        {filtered.length === 0 && <div style={{ textAlign:"center", padding:"40px", color:"rgba(255,255,255,0.25)", fontSize:13 }}>No records match.</div>}
        {filtered.slice(0, 500).map((r, i) => {
          const isSelected = selectedRecord?.catNum === r.catNum && selectedRecord?.gbifKey === r.gbifKey;
          return (
            <div key={r.catNum + i}>
              <div
                onClick={() => setSelectedRecord(isSelected ? null : r)}
                style={{ display:"grid", gridTemplateColumns:"1.2fr 2.2fr 1.2fr 1fr 0.8fr 0.6fr 0.9fr", padding:"12px 20px",
                  borderBottom: isSelected ? "none" : (i < Math.min(filtered.length,500)-1 ? "1px solid rgba(255,255,255,0.04)" : "none"),
                  fontSize:12, cursor:"pointer", transition:"background 0.1s",
                  background: isSelected ? "rgba(74,222,128,0.05)" : "transparent" }}
                onMouseEnter={e => { if (!isSelected) e.currentTarget.style.background = "rgba(255,255,255,0.03)"; }}
                onMouseLeave={e => { if (!isSelected) e.currentTarget.style.background = "transparent"; }}
              >
                <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color:"#8275ab" }}>{r.catNum}</div>
                <div style={{ fontStyle:"italic", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }}>{r.taxon}</div>
                <div style={{ color:"rgba(255,255,255,0.45)", fontSize:11 }}>{r.kingdom}</div>
                <div style={{ color:"rgba(255,255,255,0.35)", fontSize:11, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }}>{r.locality}</div>
                <div style={{ color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", fontSize:11 }}>{r.year || "—"}</div>
                <ImgCell hasImage={r.hasImage} count={r.imageCount} />
                <StatusBadge status={r.status} />
              </div>
              {isSelected && (
                <div style={{ margin:"0 12px 8px", background:"rgba(74,222,128,0.04)", border:"1px solid rgba(74,222,128,0.2)", borderRadius:10, padding:"16px 20px", animation:"fadeUp 0.15s ease" }}>
                  <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:12, marginBottom:14 }}>
                    {[
                      ["Taxon",       r.taxon],
                      ["Family",      r.family],
                      ["Kingdom",     r.kingdom],
                      ["Collector",   r.collector],
                      ["Year",        r.year || "—"],
                      ["Locality",    r.locality],
                      ["Basis",       r.basisOfRecord],
                      ["Type Status", r.typeStatus || "—"],
                      ["Identified By", r.identifiedBy],
                      ["Images",      r.imageCount || "None"],
                      ["Has Coords",  r.hasCoords ? "Yes" : "No"],
                      ["Cat. No.",    r.catNum],
                    ].map(([k, v]) => (
                      <div key={k}>
                        <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:3 }}>{k}</div>
                        <div style={{ fontSize:12, color:"rgba(255,255,255,0.8)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={String(v)}>{v}</div>
                      </div>
                    ))}
                  </div>
                  <div style={{ display:"flex", gap:10, alignItems:"center" }}>
                    {r.gbifKey && (
                      <a href={`https://www.gbif.org/occurrence/${r.gbifKey}`} target="_blank" rel="noopener noreferrer"
                        style={{ background:"#64b67a22", border:"1px solid #64b67a44", color:"#64b67a", borderRadius:7,
                          padding:"7px 16px", fontSize:12, fontFamily:"'Roboto Mono',monospace", textDecoration:"none",
                          display:"inline-flex", alignItems:"center", gap:6 }}>
                        View on GBIF ↗
                      </a>
                    )}
                    {r.gbifKey && (
                      <a href={`https://www.gbif.org/species/search?q=${encodeURIComponent(r.taxon)}`} target="_blank" rel="noopener noreferrer"
                        style={{ background:"rgba(96,165,250,0.1)", border:"1px solid rgba(96,165,250,0.3)", color:"#8275ab", borderRadius:7,
                          padding:"7px 16px", fontSize:12, fontFamily:"'Roboto Mono',monospace", textDecoration:"none",
                          display:"inline-flex", alignItems:"center", gap:6 }}>
                        Search taxon on GBIF ↗
                      </a>
                    )}
                    <button type="button" onClick={() => setSelectedRecord(null)}
                      style={{ marginLeft:"auto", background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)",
                        color:"rgba(255,255,255,0.4)", borderRadius:6, padding:"7px 14px", cursor:"pointer",
                        fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                      Close
                    </button>
                  </div>
                </div>
              )}
            </div>
          );
        })}
        {filtered.length > 500 && (
          <div style={{ padding:"13px 20px", fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textAlign:"center", borderTop:"1px solid rgba(255,255,255,0.05)" }}>
            Showing 500 of {fmt(filtered.length)} — use search to narrow down
          </div>
        )}
      </div>
    </div>
  );
}

function InstitutionsTab({ records, scanDone }) {
  const [instView,   setInstView  ] = useState("sadc");
  const [sortBy,     setSortBy    ] = useState("total");
  const [detailCode, setDetailCode] = useState(null);
  const [groupMode,  setGroupMode ] = useState("list");
  const [openCountries, setOpenCountries] = useState(() => new Set());

  if (!scanDone) return (
    <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14, animation:"fadeUp 0.3s ease" }}>
      <div style={{ fontSize:40, marginBottom:12 }}>🏛️</div>
      Load a CSV or run a GBIF scan to see institution breakdown.
    </div>
  );

  const instMap = {};
  records.forEach(r => {
    const key = r.institution || "OTHER";
    if (!instMap[key]) instMap[key] = { code:key, total:0, withImage:0, typeCount:0, countries:new Set(), color:PALETTE[Object.keys(instMap).length % PALETTE.length] };
    instMap[key].total++;
    if (r.hasImage)   instMap[key].withImage++;
    if (r.typeStatus) instMap[key].typeCount++;
    if (r.country && r.country !== "—") instMap[key].countries.add(r.country);
  });
  Object.values(instMap).forEach(inst => { inst.countries = [...inst.countries].sort(); });

  if (detailCode) return <InstDetailPage instCode={detailCode} instMap={instMap} records={records} onBack={() => setDetailCode(null)} />;

  const allInst  = Object.values(instMap);
  const sadcInst = allInst.filter(i => SADC_INST_CODES.has(i.code));
  const viewList = instView === "sadc" ? sadcInst : allInst;
  const sorted   = [...viewList].sort((a,b) => {
    if (sortBy === "total")   return b.total - a.total;
    if (sortBy === "pct")     return pct(b.withImage,b.total) - pct(a.withImage,a.total);
    if (sortBy === "missing") return (b.total-b.withImage) - (a.total-a.withImage);
    if (sortBy === "types")   return b.typeCount - a.typeCount;
    return 0;
  });
  const viewTotal  = viewList.reduce((s,i)=>s+i.total,0);
  const viewImaged = viewList.reduce((s,i)=>s+i.withImage,0);
  const viewTypes  = viewList.reduce((s,i)=>s+i.typeCount,0);

  // Group by the institution's home country (where it is physically located)
  const byCountry = {};
  sorted.forEach(inst => {
    const country = INST_HOME_COUNTRY[inst.code] || "Other / Unknown";
    if (!byCountry[country]) byCountry[country] = [];
    byCountry[country].push(inst);
  });
  const countryGroups = Object.entries(byCountry).sort((a,b) => {
    const ta = a[1].reduce((s,i)=>s+i.total,0);
    const tb = b[1].reduce((s,i)=>s+i.total,0);
    return tb - ta;
  });

  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      <div style={{ display:"flex", justifyContent:"space-between", alignItems:"center", marginBottom:20, flexWrap:"wrap", gap:12 }}>
        <div style={{ display:"flex", gap:4, flexWrap:"wrap" }}>
          <div style={{ display:"flex", gap:0, background:"rgba(255,255,255,0.04)", borderRadius:10, padding:4 }}>
            {[["sadc","🌍 SADC Holders"],["all","🌐 All Institutions"]].map(([id,label]) => (
              <button type="button" key={id} onClick={() => setInstView(id)} style={{ padding:"8px 18px", borderRadius:7, border:"none", cursor:"pointer", fontFamily:"'Roboto',sans-serif", fontSize:13, fontWeight:500, background:instView===id?"rgba(255,255,255,0.1)":"transparent", color:instView===id?"#f9fbfa":"rgba(255,255,255,0.4)", transition:"all 0.15s" }}>{label}</button>
            ))}
          </div>
          <div style={{ display:"flex", gap:0, background:"rgba(255,255,255,0.04)", borderRadius:10, padding:4 }}>
            {[["list","▤ List"],["country","🗺 By Country"]].map(([id,label]) => (
              <button type="button" key={id} onClick={() => setGroupMode(id)} style={{ padding:"8px 18px", borderRadius:7, border:"none", cursor:"pointer", fontFamily:"'Roboto',sans-serif", fontSize:13, fontWeight:500, background:groupMode===id?"rgba(255,255,255,0.1)":"transparent", color:groupMode===id?"#f9fbfa":"rgba(255,255,255,0.4)", transition:"all 0.15s" }}>{label}</button>
            ))}
          </div>
        </div>
        <div style={{ display:"flex", alignItems:"center", gap:8 }}>
          <span style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)" }}>Sort:</span>
          {[["total","Records"],["pct","% Imaged"],["missing","Missing"],["types","Types"]].map(([val,label]) => (
            <button type="button" key={val} onClick={() => setSortBy(val)} style={{ background:sortBy===val?"rgba(255,255,255,0.12)":"rgba(255,255,255,0.04)", border:`1px solid ${sortBy===val?"rgba(255,255,255,0.25)":"rgba(255,255,255,0.08)"}`, color:sortBy===val?"#f9fbfa":"rgba(255,255,255,0.4)", borderRadius:7, padding:"6px 12px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>{label}</button>
          ))}
        </div>
      </div>
      <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:12, marginBottom:24 }}>
        {[["🏛️","Institutions",viewList.length,"#8275ab"],["📋","Records",fmt(viewTotal),"rgba(255,255,255,0.7)"],["🖼️","Imaged",`${pct(viewImaged,viewTotal)}%`,"#64b67a"],["🏷️","Types",fmt(viewTypes),"#e05a2b"]].map(([icon,label,val,color]) => (
          <div key={label} style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:10, padding:"16px 20px", display:"flex", alignItems:"center", gap:14 }}>
            <div style={{ fontSize:24 }}>{icon}</div>
            <div>
              <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:22, color }}>{val}</div>
              <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.06em", marginTop:2 }}>{label}</div>
            </div>
          </div>
        ))}
      </div>
      {instView === "sadc" && (
        <div style={{ background:"rgba(74,222,128,0.05)", border:"1px solid rgba(74,222,128,0.15)", borderRadius:10, padding:"12px 18px", marginBottom:20, fontSize:12, color:"rgba(255,255,255,0.5)", display:"flex", gap:10, alignItems:"center" }}>
          <span style={{ fontSize:16 }}>🌍</span>
          <span>Showing SADC institutions that physically hold specimens. Switch to <strong style={{ color:"rgba(255,255,255,0.7)" }}>All Institutions</strong> to see every institution in the dataset.</span>
        </div>
      )}
      {sorted.length === 0 && <div style={{ textAlign:"center", padding:"40px", color:"rgba(255,255,255,0.3)", fontSize:13 }}>No SADC institutions found. Try switching to All Institutions.</div>}

      {/* ── Flat list ── */}
      {groupMode === "list" && (
        <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:16 }}>
          {sorted.map((inst, i) => (
            <InstCard key={inst.code} inst={inst} rank={i+1} onOpen={() => setDetailCode(inst.code)} />
          ))}
        </div>
      )}

      {/* ── Grouped by country ── */}
      {groupMode === "country" && (
        <div style={{ display:"flex", flexDirection:"column", gap:8 }}>
          {countryGroups.map(([country, insts]) => (
            <CountryGroup key={country} country={country} insts={insts}
              open={openCountries.has(country)}
              onToggle={() => setOpenCountries(prev => {
                const next = new Set(prev);
                next.has(country) ? next.delete(country) : next.add(country);
                return next;
              })}
              onOpen={(code) => setDetailCode(code)} />
          ))}
        </div>
      )}
      {sorted.length > 0 && (
        <div style={{ marginTop:24, background:"rgba(251,113,133,0.04)", border:"1px solid rgba(251,113,133,0.15)", borderRadius:12, padding:"24px" }}>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:15, color:"#e05a2b", marginBottom:16 }}>📊 Coverage Gap Analysis</div>
          <div style={{ display:"flex", flexDirection:"column", gap:10 }}>
            {[...sorted].sort((a,b)=>(b.total-b.withImage)-(a.total-a.withImage)).slice(0,5).map(inst => {
              const missing = inst.total - inst.withImage;
              const maxMissing = sorted.reduce((m,x)=>Math.max(m,x.total-x.withImage),0);
              return (
                <div key={inst.code} style={{ display:"flex", alignItems:"center", gap:14 }}>
                  <div style={{ width:60, fontFamily:"'Roboto Mono',monospace", fontSize:12, color:inst.color, fontWeight:700 }}>{inst.code}</div>
                  <div style={{ flex:1, background:"rgba(255,255,255,0.06)", borderRadius:99, height:10, overflow:"hidden" }}>
                    <div style={{ width:`${pct(missing,maxMissing)}%`, height:"100%", background:`linear-gradient(90deg,${inst.color}88,${inst.color})`, borderRadius:99, transition:"width 0.5s ease" }} />
                  </div>
                  <div style={{ width:130, textAlign:"right", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)" }}>{fmt(missing)} unimaged · {pct(inst.withImage,inst.total)}% done</div>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}

// ─── Leaflet loader ───────────────────────────────────────────────────────────
function useLeaflet(cb, onFail) {
  useEffect(() => {
    function init() { cb(window.L); }
    if (window.L) { init(); return; }

    // Timeout — if Leaflet doesn't load within 5s, signal failure
    const timeout = setTimeout(() => {
      if (!window.L && onFail) onFail();
    }, 5000);

    if (!document.getElementById("leaflet-css")) {
      const css = document.createElement("link");
      css.id = "leaflet-css"; css.rel = "stylesheet";
      css.href = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css";
      document.head.appendChild(css);
    }
    if (!document.getElementById("leaflet-js")) {
      const js = document.createElement("script");
      js.id = "leaflet-js";
      js.src = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.js";
      js.onload = () => { clearTimeout(timeout); init(); };
      js.onerror = () => { clearTimeout(timeout); if (onFail) onFail(); };
      document.head.appendChild(js);
    } else {
      let checks = 0;
      const check = setInterval(() => {
        checks++;
        if (window.L) { clearInterval(check); clearTimeout(timeout); init(); }
        else if (checks > 100) { clearInterval(check); } // stop polling after 5s regardless
      }, 50);
    }
    return () => clearTimeout(timeout);
  }, []);
}

// Biodiversity potential index per province (species richness proxy from literature)
const PROVINCE_POTENTIAL = {
  "Western Cape": 9600, "Limpopo": 8900, "KwaZulu-Natal": 8200,
  "Eastern Cape": 7400, "Mpumalanga": 6800, "Northern Cape": 6100,
  "North West": 4200, "Free State": 3800, "Gauteng": 3100,
};

const SA_PROVINCES = ["Western Cape","Eastern Cape","Northern Cape","North West",
  "Free State","KwaZulu-Natal","Gauteng","Limpopo","Mpumalanga"];

// Embedded SA provinces GeoJSON — no network fetch needed, loads instantly
const SA_PROVINCES_GEOJSON = {"type":"FeatureCollection","features":[{"type":"Feature","properties":{"name":"Western Cape","NAME":"Western Cape","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[17.86,-28.79],[19.34,-28.63],[20.24,-28.92],[21.14,-29.31],[22.16,-29.64],[22.78,-30.09],[23.38,-30.65],[23.63,-31.15],[22.82,-31.54],[22.0,-31.67],[21.0,-31.73],[20.12,-31.6],[19.38,-31.88],[18.77,-32.3],[18.37,-32.55],[17.85,-33.0],[17.35,-33.36],[17.0,-32.93],[16.48,-32.14],[16.52,-31.58],[16.97,-30.65],[17.36,-29.5],[17.86,-28.79]]]}},{"type":"Feature","properties":{"name":"Northern Cape","NAME":"Northern Cape","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[16.48,-28.58],[17.86,-28.79],[17.36,-29.5],[16.97,-30.65],[16.52,-31.58],[16.48,-32.14],[17.0,-32.93],[17.35,-33.36],[17.85,-33.0],[18.37,-32.55],[18.77,-32.3],[19.38,-31.88],[20.12,-31.6],[21.0,-31.73],[22.0,-31.67],[22.82,-31.54],[23.63,-31.15],[24.02,-31.0],[25.2,-30.0],[25.7,-30.0],[26.5,-31.5],[27.0,-31.5],[26.8,-29.0],[26.5,-27.0],[26.0,-26.5],[25.0,-26.5],[24.0,-26.7],[23.0,-26.5],[22.0,-26.5],[21.0,-26.0],[20.0,-24.0],[19.0,-23.5],[18.0,-22.9],[17.0,-23.0],[16.45,-24.0],[16.45,-28.58]]]}},{"type":"Feature","properties":{"name":"Eastern Cape","NAME":"Eastern Cape","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[23.38,-30.65],[22.78,-30.09],[22.16,-29.64],[21.14,-29.31],[20.24,-28.92],[19.34,-28.63],[17.86,-28.79],[19.34,-28.63],[20.24,-28.92],[21.14,-29.31],[22.16,-29.64],[22.78,-30.09],[23.38,-30.65],[24.02,-31.0],[25.7,-30.0],[25.2,-30.0],[26.5,-31.5],[27.0,-31.5],[27.46,-31.65],[28.04,-31.52],[28.36,-31.06],[28.85,-30.49],[29.5,-29.9],[29.9,-29.49],[30.3,-29.0],[30.2,-28.6],[29.55,-28.0],[28.8,-27.5],[28.13,-27.3],[27.46,-27.0],[27.0,-27.3],[26.5,-27.0],[26.0,-26.5],[25.0,-26.5],[24.0,-26.7],[23.0,-26.5],[23.38,-30.65]]]}},{"type":"Feature","properties":{"name":"Free State","NAME":"Free State","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[24.02,-31.0],[25.7,-30.0],[26.5,-31.5],[27.0,-31.5],[27.46,-31.65],[28.04,-31.52],[28.36,-31.06],[28.85,-30.49],[29.5,-29.9],[29.9,-29.49],[29.55,-28.0],[28.8,-27.5],[28.13,-27.3],[27.46,-27.0],[27.0,-27.3],[26.5,-27.0],[26.0,-26.5],[25.0,-26.5],[24.0,-26.7],[24.02,-31.0]]]}},{"type":"Feature","properties":{"name":"KwaZulu-Natal","NAME":"KwaZulu-Natal","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[29.55,-28.0],[30.2,-28.6],[30.3,-29.0],[29.9,-29.49],[29.5,-29.9],[28.85,-30.49],[28.36,-31.06],[28.04,-31.52],[27.46,-31.65],[27.46,-30.85],[27.9,-30.0],[28.3,-29.5],[28.7,-29.0],[29.2,-28.6],[29.55,-28.0]]]}},{"type":"Feature","properties":{"name":"North West","NAME":"North West","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[22.0,-26.5],[23.0,-26.5],[24.0,-26.7],[25.0,-26.5],[26.0,-26.5],[26.5,-27.0],[27.0,-27.3],[27.46,-27.0],[28.13,-27.3],[27.6,-26.6],[27.1,-25.8],[26.5,-25.5],[26.0,-25.0],[25.0,-24.7],[24.0,-24.0],[23.0,-24.0],[22.0,-24.0],[22.0,-26.5]]]}},{"type":"Feature","properties":{"name":"Gauteng","NAME":"Gauteng","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[27.0,-27.3],[27.46,-27.0],[28.13,-27.3],[28.8,-27.5],[29.55,-28.0],[29.2,-28.6],[28.7,-29.0],[28.3,-29.5],[27.9,-30.0],[27.46,-30.85],[27.46,-31.65],[27.0,-31.5],[27.0,-27.3]]]}},{"type":"Feature","properties":{"name":"Mpumalanga","NAME":"Mpumalanga","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[28.13,-27.3],[28.8,-27.5],[29.55,-28.0],[29.2,-28.6],[28.7,-29.0],[28.3,-29.5],[27.9,-30.0],[27.46,-30.85],[27.46,-31.65],[28.04,-31.52],[28.36,-31.06],[28.85,-30.49],[29.5,-29.9],[29.9,-29.49],[30.3,-29.0],[30.2,-28.6],[31.0,-28.0],[32.0,-26.8],[32.0,-25.5],[31.5,-25.0],[31.0,-24.5],[30.0,-24.0],[29.5,-23.5],[29.0,-23.0],[28.5,-22.8],[28.0,-23.5],[28.13,-27.3]]]}},{"type":"Feature","properties":{"name":"Limpopo","NAME":"Limpopo","admin":"South Africa"},"geometry":{"type":"Polygon","coordinates":[[[27.0,-27.3],[26.5,-27.0],[26.0,-26.5],[25.0,-26.5],[24.0,-26.7],[23.0,-26.5],[22.0,-26.5],[22.0,-24.0],[23.0,-24.0],[24.0,-24.0],[25.0,-24.7],[26.0,-25.0],[26.5,-25.5],[27.1,-25.8],[27.6,-26.6],[28.13,-27.3],[28.0,-23.5],[28.5,-22.8],[29.0,-23.0],[29.5,-23.5],[30.0,-24.0],[31.0,-24.5],[31.5,-25.0],[32.0,-25.5],[32.0,-26.8],[31.0,-28.0],[30.2,-28.6],[29.55,-28.0],[28.8,-27.5],[28.13,-27.3]]]}}]};

// ─── Province Tab — full rebuild ──────────────────────────────────────────────
function ProvinceTab({ records, scanDone, mapVisitCount }) {
  const [mapMode,      setMapMode     ] = useState("total");
  const [playing,      setPlaying     ] = useState(false);
  const [decade,       setDecade      ] = useState(null);  // null = all time
  const [selectedProv, setSelectedProv] = useState(null);
  const [filterKingdom, setFilterKingdom] = useState("all");
  const [ready,        setReady       ] = useState(!!window.L);
  const [mapFailed,    setMapFailed   ] = useState(false);
  const mapDiv    = useRef(null);
  const mapInst   = useRef(null);
  const geoLayer  = useRef(null);
  const playTimer = useRef(null);

  useLeaflet(() => setReady(true), () => setMapFailed(true));

  const safeRecords = records || [];
  const filteredRecords = useMemo(() =>
    filterKingdom === "all" ? safeRecords : safeRecords.filter(r => r.kingdom === filterKingdom),
  [safeRecords, filterKingdom]);

  // ── Kingdom list for filter bar ──
  const kingdoms = useMemo(() =>
    [...new Set(safeRecords.map(r => r.kingdom).filter(Boolean))].sort(),
  [safeRecords]);

  // ── Decade list ──
  const decades = useMemo(() => {
    const set = new Set();
    filteredRecords.forEach(r => { if (r.year) set.add(Math.floor(r.year / 10) * 10); });
    return Array.from(set).sort();
  }, [filteredRecords]);

  // ── Province stats (filtered by decade) ──
  const provinceStats = useMemo(() => {
    const stats = {};
    SA_PROVINCES.forEach(p => {
      stats[p] = { total:0, withImage:0, byDecade:{}, families:new Set(),
                   institutions:new Set(), collectors:new Set(), kingdoms:{},
                   instCounts:{} };
    });
    filteredRecords.forEach(r => {
      const p = r.province;
      if (!p || !stats[p]) return;
      const d = r.year ? Math.floor(r.year / 10) * 10 : null;
      if (!stats[p].byDecade[d]) stats[p].byDecade[d] = 0;
      stats[p].byDecade[d]++;
      stats[p].total++;
      if (r.hasImage) stats[p].withImage++;
      if (r.family && r.family !== "—") stats[p].families.add(r.family);
      if (r.institution) {
        stats[p].institutions.add(r.institution);
        stats[p].instCounts[r.institution] = (stats[p].instCounts[r.institution]||0)+1;
      }
      if (r.collector && r.collector !== "—") stats[p].collectors.add(r.collector);
      if (r.kingdom) stats[p].kingdoms[r.kingdom] = (stats[p].kingdoms[r.kingdom]||0)+1;
    });
    // Pre-compute topInst per province
    SA_PROVINCES.forEach(p => {
      stats[p].topInst = Object.entries(stats[p].instCounts).sort((a,b)=>b[1]-a[1]).slice(0,3);
    });
    return stats;
  }, [filteredRecords]);

  // ── Filtered stats for current decade view ──
  const displayStats = useMemo(() => {
    if (decade === null) return provinceStats;
    const stats = {};
    SA_PROVINCES.forEach(p => {
      const base = provinceStats[p];
      stats[p] = { ...base, total: base.byDecade[decade] || 0, withImage: 0 };
    });
    return stats;
  }, [provinceStats, decade]);

  const maxTotal = useMemo(() =>
    Math.max(1, ...SA_PROVINCES.map(p => displayStats[p]?.total || 0)),
  [displayStats]);

  // ── Gap score: records relative to biodiversity potential ──
  const gapScore = (name) => {
    const potential = PROVINCE_POTENTIAL[name] || 5000;
    const total = displayStats[name]?.total || 0;
    const density = total / potential;
    const maxDensity = Math.max(0.001, ...SA_PROVINCES.map(p =>
      (displayStats[p]?.total||0) / (PROVINCE_POTENTIAL[p]||5000)));
    return density / maxDensity; // 0 = worst gap, 1 = best collected
  };

  const getColor = (name) => {
    const s = displayStats[name] || { total:0, withImage:0 };
    if (mapMode === "total") {
      if (!s.total) return "#1c2128";
      const t = s.total / maxTotal;
      return `rgba(74,222,128,${(0.2 + t * 0.8).toFixed(2)})`;
    }
    if (mapMode === "coverage") {
      if (!s.total) return "#1c2128";
      const p = s.withImage / s.total;
      return `rgba(96,165,250,${(0.2 + p * 0.8).toFixed(2)})`;
    }
    if (mapMode === "gap") {
      if (!s.total) return "#2a1a1a";
      const g = gapScore(name);
      // Red = under-collected, green = well-collected relative to potential
      const r = Math.round(251 * (1 - g));
      const gr = Math.round(222 * g);
      return `rgba(${r},${gr},74,0.75)`;
    }
    if (mapMode === "urgency") {
      if (!s.total) return "#1c2128";
      const unimaged = 1 - (s.withImage / s.total);
      const gap = 1 - gapScore(name);
      const score = (unimaged * 0.6 + gap * 0.4);
      return `rgba(251,${Math.round(113*(1-score))},74,${(0.25 + score*0.75).toFixed(2)})`;
    }
    return "#1c2128";
  };

  const getOutlineColor = (name) => {
    if (mapMode === "urgency") {
      const s = displayStats[name] || { total:0, withImage:0 };
      if (!s.total) return "rgba(255,255,255,0.1)";
      const unimaged = 1 - (s.withImage / s.total);
      if (unimaged > 0.85) return "#e05a2b";
    }
    return selectedProv === name ? "#fff" : "rgba(255,255,255,0.2)";
  };

  // ── Decade animation ──
  useEffect(() => {
    if (!playing) { clearInterval(playTimer.current); return; }
    if (decades.length === 0) { setPlaying(false); return; }
    let idx = decade === null ? 0 : decades.indexOf(decade);
    if (idx < 0) idx = 0;
    playTimer.current = setInterval(() => {
      idx++;
      if (idx >= decades.length) { setPlaying(false); setDecade(null); return; }
      setDecade(decades[idx]);
    }, 800);
    return () => clearInterval(playTimer.current);
  }, [playing, decades]);

  // ── Init Leaflet map ──
  useEffect(() => {
    if (!ready || !mapDiv.current || mapInst.current) return;
    const L = window.L;
    const map = L.map(mapDiv.current, { center:[-29,25], zoom:5, zoomControl:true, scrollWheelZoom:true });
    L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_nolabels/{z}/{x}/{y}{r}.png", {
      attribution:"© OpenStreetMap © CARTO", subdomains:"abcd", maxZoom:19,
    }).addTo(map);
    L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_only_labels/{z}/{x}/{y}{r}.png", {
      subdomains:"abcd", maxZoom:19, pane:"shadowPane",
    }).addTo(map);
    mapInst.current = map;
    return () => { map.remove(); mapInst.current = null; };
  }, [ready]);

  const flyToProvince = useRef(null);

  // ── Invalidate map size when tab is revisited (div was hidden) ──
  useEffect(() => {
    if (!mapVisitCount || !mapInst.current) return;
    setTimeout(() => {
      try { mapInst.current.invalidateSize({ animate: false }); } catch(e) {}
    }, 50);
  }, [mapVisitCount]);

  // ── Fly to province when selectedProv changes ──
  useEffect(() => {
    if (!selectedProv || !flyToProvince.current) return;
    setTimeout(() => {
      try { flyToProvince.current(selectedProv); } catch(e) {}
    }, 350);
  }, [selectedProv]);

  const selectedProvRef = useRef(selectedProv);
  useEffect(() => { selectedProvRef.current = selectedProv; }, [selectedProv]);

  const [geoJsonReady, setGeoJsonReady] = useState(!!window._saGeoJson);
  const [geoFailed,    setGeoFailed   ] = useState(false);

  // ── Fetch GeoJSON once — cached in window._saGeoJson after first load ──
  useEffect(() => {
    if (!ready) return;
    if (window._saGeoJson) { setGeoJsonReady(true); return; }
    if (window._saGeoJsonFetching) return;
    window._saGeoJsonFetching = true;
    setGeoFailed(false);
    const urls = [
      "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_admin_1_states_provinces.geojson",
      "https://raw.githubusercontent.com/datasets/geo-admin1-us/master/data/admin1.geojson", // fallback (unused)
    ];
    fetch(urls[0])
      .then(r => { if (!r.ok) throw new Error(r.status); return r.json(); })
      .then(data => {
        window._saGeoJsonFetching = false;
        window._saGeoJson = { ...data, features: data.features.filter(f => f.properties.admin === "South Africa") };
        setGeoJsonReady(true);
      })
      .catch(() => {
        window._saGeoJsonFetching = false;
        setGeoFailed(true);
      });
  }, [ready]);

  // ── Draw / redraw GeoJSON layer — only reruns on mode/data change, not selectedProv ──
  useEffect(() => {
    if (!ready || !geoJsonReady || !mapInst.current || !window._saGeoJson) return;
    const L = window.L;
    const map = mapInst.current;

    const draw = (geoJson) => {
      if (geoLayer.current) { geoLayer.current.remove(); geoLayer.current = null; }
      const layerByName = {};
      geoLayer.current = L.geoJSON(geoJson, {
        style: f => {
          const name = f.properties.name || f.properties.NAME || f.properties.name_en || "";
          const normed = PROVINCE_ALIASES[name.toLowerCase()] || name;
          return {
            fillColor: getColor(normed),
            fillOpacity: 0.82,
            color: getOutlineColor(normed),
            weight: selectedProvRef.current === normed ? 2.5 : 1.5,
          };
        },
        onEachFeature: (f, layer) => {
          const raw = f.properties.name || f.properties.NAME || f.properties.name_en || "";
          const name = PROVINCE_ALIASES[raw.toLowerCase()] || raw;
          layerByName[name] = layer;
          const s = displayStats[name] || { total:0, withImage:0 };
          const gap = gapScore(name);
          const potential = PROVINCE_POTENTIAL[name] || "—";
          layer.bindTooltip(
            `<div style="font-family:monospace;line-height:2;padding:4px 6px;min-width:180px">
              <strong style="font-size:13px">${name}</strong><br/>
              Records: <strong>${s.total.toLocaleString()}</strong><br/>
              Imaged: <strong>${s.withImage.toLocaleString()} (${s.total>0?((s.withImage/s.total)*100).toFixed(1):0}%)</strong><br/>
              Species potential: <strong>~${(potential).toLocaleString()}</strong><br/>
              Collection gap: <strong style="color:${gap<0.4?"#e05a2b":gap<0.7?"#f19b41":"#64b67a"}">${gap<0.4?"HIGH":gap<0.7?"MEDIUM":"LOW"}</strong>
            </div>`,
            { sticky:true, opacity:0.97 }
          );
          layer.on("click", () => {
            setSelectedProv(p => p === name ? null : name);
          });
        },
      }).addTo(map);

      flyToProvince.current = (provName) => {
        const l = layerByName[provName];
        if (!l) return;
        try {
          const bounds = l.getBounds();
          if (bounds.isValid()) {
            map.invalidateSize({ animate: false });
            map.flyToBounds(bounds, { padding:[40,40], maxZoom:7, duration:0.7 });
          }
        } catch(e) {}
      };
    };

    draw(window._saGeoJson);
  }, [ready, geoJsonReady, mapMode, displayStats]);

  // ── Update province highlight style without rebuilding the whole layer ──
  useEffect(() => {
    if (!geoLayer.current) return;
    geoLayer.current.eachLayer(layer => {
      const raw = layer.feature?.properties?.name || layer.feature?.properties?.NAME || layer.feature?.properties?.name_en || "";
      const name = PROVINCE_ALIASES[raw.toLowerCase()] || raw;
      layer.setStyle({
        color: getOutlineColor(name),
        weight: selectedProv === name ? 2.5 : 1.5,
      });
    });
  }, [selectedProv]);

  // ── Drill-down panel data ──
  const drillData = useMemo(() => {
    if (!selectedProv) return null;
    const s = provinceStats[selectedProv];
    if (!s) return null;
    const topFamilies = Object.entries(
      filteredRecords.filter(r => r.province === selectedProv)
        .reduce((acc, r) => { acc[r.family||"Unknown"] = (acc[r.family||"Unknown"]||0)+1; return acc; }, {})
    ).sort((a,b)=>b[1]-a[1]).slice(0,8);

    const topInstitutions = Object.entries(
      filteredRecords.filter(r => r.province === selectedProv)
        .reduce((acc, r) => { acc[r.institution||"Unknown"] = (acc[r.institution||"Unknown"]||0)+1; return acc; }, {})
    ).sort((a,b)=>b[1]-a[1]).slice(0,6);

    const decadeData = Object.entries(s.byDecade)
      .filter(([d]) => d !== "null")
      .sort(([a],[b]) => Number(a)-Number(b))
      .map(([d,v]) => ({ decade: d+"s", count: v }));

    const dominantKingdom = Object.entries(s.kingdoms).sort((a,b)=>b[1]-a[1])[0];

    return { s, topFamilies, topInstitutions, decadeData, dominantKingdom };
  }, [selectedProv, filteredRecords, provinceStats]);

  const modeButtons = [
    { id:"total",    label:"# Records",   color:"#64b67a", desc:"Total specimen records per province" },
    { id:"coverage", label:"% Imaged",    color:"#8275ab", desc:"Proportion with digital images" },
    { id:"gap",      label:"Collection Gap", color:"#f19b41", desc:"Records vs biodiversity potential" },
    { id:"urgency",  label:"Urgency",     color:"#e05a2b", desc:"Low imaging + high gap = highest urgency" },
  ];

  const totalRecords = SA_PROVINCES.reduce((s,p)=>(s + (displayStats[p]?.total||0)),0);

  return (
    <div style={{ display:"flex", flexDirection:"column", gap:20, animation:"fadeUp 0.3s ease" }}>

      {/* ── Header + mode controls ── */}
      <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", flexWrap:"wrap", gap:12 }}>
        <div>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:22, letterSpacing:"-0.5px" }}>
            Provincial Collection Atlas
          </div>
          <div style={{ fontSize:13, color:"rgba(255,255,255,0.4)", marginTop:4 }}>
            {decade !== null ? `Showing decade: ${decade}s` : "All time"} · {fmt(totalRecords)} records mapped · click a province to drill down
          </div>
        </div>
        <div style={{ display:"flex", gap:8, flexWrap:"wrap" }}>
          {modeButtons.map(({ id, label, color }) => (
            <button type="button" key={id} onClick={() => setMapMode(id)}
              title={modeButtons.find(m=>m.id===id)?.desc}
              style={{ padding:"7px 14px", borderRadius:8, border:`1px solid ${mapMode===id?color+"66":"rgba(255,255,255,0.1)"}`,
                cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:11,
                background: mapMode===id ? color+"22" : "rgba(255,255,255,0.03)",
                color: mapMode===id ? color : "rgba(255,255,255,0.45)", transition:"all 0.15s" }}>
              {label}
            </button>
          ))}
        </div>

        {/* Kingdom filter */}
        {kingdoms.length > 0 && (
          <div style={{ display:"flex", gap:6, flexWrap:"wrap", alignItems:"center" }}>
            <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textTransform:"uppercase", letterSpacing:"0.08em", marginRight:2 }}>Kingdom</span>
            {["all", ...kingdoms].map(k => {
              const KCOL = { Plantae:"#64b67a", Animalia:"#8275ab", Fungi:"#f19b41", Chromista:"#8275ab", Bacteria:"#e05a2b", Archaea:"#e05a2b" };
              const col = KCOL[k] || "#94a3b8";
              const active = filterKingdom === k;
              return (
                <button type="button" key={k} onClick={() => { setFilterKingdom(k); setSelectedProv(null); }}
                  style={{ padding:"4px 12px", borderRadius:20, border:`1px solid ${active ? col+"88" : "rgba(255,255,255,0.1)"}`,
                    cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:10,
                    background: active ? col+"22" : "rgba(255,255,255,0.03)",
                    color: active ? col : "rgba(255,255,255,0.4)", transition:"all 0.15s" }}>
                  {k === "all" ? "All" : k}
                </button>
              );
            })}
          </div>
        )}
      </div>

      {/* ── Map + drill-down ── */}
      <div style={{ display:"grid", gridTemplateColumns: selectedProv ? "1fr 1fr" : "1fr", gap:16, transition:"all 0.3s" }}>

        {/* Map */}
        <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:14, overflow:"hidden" }}>
          <div ref={mapFailed ? null : mapDiv} style={{ width:"100%", height:480, background:"#0d1a12" }}>
            {mapFailed
              ? <div style={{ display:"flex", flexDirection:"column", alignItems:"center", justifyContent:"center", height:"100%", gap:10, color:"rgba(255,255,255,0.3)", fontSize:13, padding:32, textAlign:"center" }}>
                  <div style={{ fontSize:36 }}>🗺️</div>
                  <div style={{ color:"rgba(255,255,255,0.5)", fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:15 }}>Interactive map unavailable</div>
                  <div style={{ fontSize:12, color:"rgba(255,255,255,0.25)", fontFamily:"'Roboto Mono',monospace", maxWidth:280, lineHeight:1.8 }}>
                    The Leaflet map library could not be loaded.<br/>All province data and charts below are still fully functional.
                  </div>
                </div>
              : geoFailed
              ? <div style={{ display:"flex", flexDirection:"column", alignItems:"center", justifyContent:"center", height:"100%", gap:10, fontSize:13, padding:32, textAlign:"center" }}>
                  <div style={{ fontSize:36 }}>🗺️</div>
                  <div style={{ color:"rgba(255,255,255,0.5)", fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:15 }}>Province boundaries unavailable</div>
                  <div style={{ fontSize:12, color:"rgba(255,255,255,0.25)", fontFamily:"'Roboto Mono',monospace", maxWidth:300, lineHeight:1.8 }}>
                    Could not load province boundary data.<br/>All charts and statistics below are still fully functional.
                  </div>
                </div>
              : !ready && <div style={{ display:"flex", alignItems:"center", justifyContent:"center", height:"100%", color:"rgba(255,255,255,0.3)", fontSize:13 }}>Loading map…</div>
            }
          </div>

          {/* Legend */}
          <div style={{ padding:"12px 20px", display:"flex", alignItems:"center", gap:12, borderTop:"1px solid rgba(255,255,255,0.06)" }}>
            <span style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
              {mapMode === "gap" ? "Under-collected" : mapMode === "urgency" ? "Low urgency" : "Low"}
            </span>
            <div style={{ flex:1, height:6, borderRadius:99, background:
              mapMode==="total"    ? "linear-gradient(90deg,rgba(74,222,128,0.15),rgba(74,222,128,0.9))" :
              mapMode==="coverage" ? "linear-gradient(90deg,rgba(96,165,250,0.15),rgba(96,165,250,0.9))" :
              mapMode==="gap"      ? "linear-gradient(90deg,#e05a2b,#f19b41,#64b67a)" :
                                     "linear-gradient(90deg,rgba(74,200,74,0.4),rgba(251,113,74,0.9))"
            }} />
            <span style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
              {mapMode === "gap" ? "Well-collected" : mapMode === "urgency" ? "High urgency" : "High"}
            </span>
            {mapMode === "urgency" && (
              <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#e05a2b", marginLeft:8 }}>
                ● red outline = &gt;85% unimaged
              </span>
            )}
          </div>
        </div>

        {/* Drill-down panel */}
        {selectedProv && drillData && (
          <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:14, padding:"20px", overflow:"auto" }}>
            <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", marginBottom:16 }}>
              <div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:17 }}>{selectedProv}</div>
                <div style={{ fontSize:11, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", marginTop:2 }}>
                  {drillData.dominantKingdom ? `Dominant: ${drillData.dominantKingdom[0]}` : ""}
                </div>
              </div>
              <button type="button" onClick={() => setSelectedProv(null)}
                style={{ background:"rgba(255,255,255,0.06)", border:"1px solid rgba(255,255,255,0.1)", color:"rgba(255,255,255,0.5)", borderRadius:6, padding:"4px 10px", cursor:"pointer", fontSize:13 }}>✕</button>
            </div>

            {/* Key stats */}
            <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:8, marginBottom:16 }}>
              {[
                { label:"Total Records",  val:fmt(drillData.s.total),                         color:"#8275ab" },
                { label:"Imaged",         val:`${drillData.s.total>0?((drillData.s.withImage/drillData.s.total)*100).toFixed(1):0}%`, color:"#64b67a" },
                { label:"Sp. Potential",  val:`~${(PROVINCE_POTENTIAL[selectedProv]||"—").toLocaleString()}`, color:"#f19b41" },
                { label:"Gap Level",      val:gapScore(selectedProv)<0.4?"HIGH":gapScore(selectedProv)<0.7?"MEDIUM":"LOW",
                  color:gapScore(selectedProv)<0.4?"#e05a2b":gapScore(selectedProv)<0.7?"#f19b41":"#64b67a" },
                { label:"Institutions",   val:drillData.s.institutions.size,                  color:"#8275ab" },
                { label:"Collectors",     val:fmt(drillData.s.collectors.size),               color:"#8275ab" },
              ].map(({ label, val, color }) => (
                <div key={label} style={{ background:"rgba(255,255,255,0.04)", borderRadius:8, padding:"10px 12px" }}>
                  <div style={{ fontSize:18, fontWeight:800, color, fontFamily:"'Roboto',sans-serif" }}>{val}</div>
                  <div style={{ fontSize:10, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", textTransform:"uppercase", marginTop:2 }}>{label}</div>
                </div>
              ))}
            </div>

            {/* Top families */}
            <div style={{ marginBottom:8 }}>
              <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Top Families</div>
              {drillData.topFamilies.map(([fam, count], i) => {
                const maxFam = drillData.topFamilies[0]?.[1] || 1;
                return (
                  <div key={fam} style={{ display:"flex", alignItems:"center", gap:12, marginBottom:7 }}>
                    <div style={{ width:14, fontSize:10, color:"rgba(255,255,255,0.25)", fontFamily:"'Roboto Mono',monospace", textAlign:"right" }}>{i+1}</div>
                    <div style={{ flex:1, fontSize:12, fontStyle:"italic", color:"rgba(255,255,255,0.8)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }}>{fam}</div>
                    <div style={{ width:80, flexShrink:0 }}><Bar value={count} max={maxFam} color="#64b67a66" height={6} /></div>
                    <div style={{ width:40, fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textAlign:"right" }}>{fmt(count)}</div>
                  </div>
                );
              })}
            </div>
          </div>
        )}
      </div>

      {/* ── Decade animation timeline ── */}
      {decades.length > 0 && (
        <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"16px 20px" }}>
          <div style={{ display:"flex", alignItems:"center", gap:16, marginBottom:12 }}>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:13 }}>Collection History</div>
            <div style={{ fontSize:11, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace" }}>
              Watch how specimen collection spread across provinces over time
            </div>
            <div style={{ marginLeft:"auto", display:"flex", gap:8, alignItems:"center" }}>
              <button type="button" onClick={() => { setDecade(null); setPlaying(false); }}
                style={{ padding:"5px 12px", borderRadius:6, border:"1px solid rgba(255,255,255,0.1)", background:"rgba(255,255,255,0.04)", color:"rgba(255,255,255,0.5)", cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:11 }}>
                All time
              </button>
              <button type="button" onClick={() => setPlaying(p => !p)}
                style={{ padding:"5px 16px", borderRadius:6, border:"none", background: playing ? "#e05a2b33" : "#8275ab33",
                  color: playing ? "#e05a2b" : "#8275ab", cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:12, fontWeight:700 }}>
                {playing ? "⏹ Stop" : "▶ Play"}
              </button>
            </div>
          </div>
          {/* Decade scrubber */}
          <div style={{ display:"flex", gap:4, flexWrap:"wrap" }}>
            {decades.map(d => {
              const isActive = decade === d;
              const totalForDecade = SA_PROVINCES.reduce((sum,p) => sum + (provinceStats[p]?.byDecade[d]||0), 0);
              const maxDecadeTotal = Math.max(1, ...decades.map(dd => SA_PROVINCES.reduce((s,p)=>s+(provinceStats[p]?.byDecade[dd]||0),0)));
              return (
                <button type="button" key={d} onClick={() => { setDecade(isActive ? null : d); setPlaying(false); }}
                  style={{ display:"flex", flexDirection:"column", alignItems:"center", gap:3, padding:"6px 10px", borderRadius:6,
                    border:`1px solid ${isActive?"#f19b4166":"rgba(255,255,255,0.08)"}`,
                    background: isActive ? "#f19b4122" : "rgba(255,255,255,0.02)",
                    cursor:"pointer", minWidth:52 }}>
                  <div style={{ height:24, width:"100%", display:"flex", alignItems:"flex-end", justifyContent:"center" }}>
                    <div style={{ width:14, borderRadius:"2px 2px 0 0",
                      height:`${Math.max(2,(totalForDecade/maxDecadeTotal)*22)}px`,
                      background: isActive ? "#f19b41" : "rgba(167,139,250,0.4)" }} />
                  </div>
                  <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color: isActive ? "#f19b41" : "rgba(255,255,255,0.35)" }}>{d}s</div>
                </button>
              );
            })}
          </div>
        </div>
      )}

      {/* ── Collection Timeline (province drill-down) ── */}
      {selectedProv && drillData && drillData.decadeData.length > 0 && (
        <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px" }}>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:4 }}>
            Collection Timeline — {selectedProv}
          </div>
          <div style={{ fontSize:11, color:"rgba(255,255,255,0.3)", fontFamily:"'Roboto Mono',monospace", marginBottom:16 }}>
            Specimens collected per decade · highlighted bar = active decade filter
          </div>
          <div style={{ display:"flex", alignItems:"flex-end", gap:4, height:80 }}>
            {(() => {
              const maxC = Math.max(1, ...drillData.decadeData.map(d => d.count));
              return drillData.decadeData.map(({ decade: d, count }) => (
                <div key={d} style={{ flex:1, display:"flex", flexDirection:"column", alignItems:"center", justifyContent:"flex-end", gap:0 }}>
                  <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginBottom:3 }}>
                    {count > 0 ? count.toLocaleString() : ""}
                  </div>
                  <div style={{
                    width:"100%",
                    height:`${Math.max(3,(count/maxC)*64)}px`,
                    background: decade !== null && d === decade+"s" ? "#f19b41" : "#8275ab66",
                    borderRadius:"3px 3px 0 0",
                    transition:"background 0.2s"
                  }} />
                </div>
              ));
            })()}
          </div>
          {/* X-axis labels */}
          <div style={{ display:"flex", gap:4, marginTop:6, borderTop:"1px solid rgba(255,255,255,0.06)", paddingTop:6 }}>
            {drillData.decadeData.map(({ decade: d }) => (
              <div key={d} style={{ flex:1, fontSize:9, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", textAlign:"center" }}>
                {d.replace("s","")}
              </div>
            ))}
          </div>
        </div>
      )}

      {/* ── Province comparison table ── */}
      <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px" }}>
        <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:16 }}>Province Comparison</div>
        <div style={{ display:"grid", gridTemplateColumns:"repeat(auto-fill,minmax(280px,1fr))", gap:10 }}>
          {SA_PROVINCES.map(p => {
            const s = displayStats[p] || { total:0, withImage:0 };
            const gap = gapScore(p);
            const imgPct = s.total > 0 ? (s.withImage/s.total)*100 : 0;
            const urgency = s.total > 0 ? ((1-(s.withImage/s.total))*0.6 + (1-gap)*0.4) : 0;
            const topInst = displayStats[p]?.topInst || provinceStats[p]?.topInst || [];
            return (
              <div key={p} onClick={() => setSelectedProv(prev => prev===p ? null : p)}
                style={{ padding:"12px 16px", borderRadius:10, cursor:"pointer",
                  background: selectedProv===p ? "rgba(167,139,250,0.08)" : "rgba(255,255,255,0.02)",
                  border:`1px solid ${selectedProv===p?"rgba(167,139,250,0.3)":"rgba(255,255,255,0.07)"}`,
                  transition:"all 0.15s" }}>
                <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", marginBottom:8 }}>
                  <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:13 }}>{p}</div>
                  <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", padding:"2px 7px", borderRadius:99,
                    background: urgency>0.6?"#e05a2b22":urgency>0.35?"#f19b4122":"#64b67a22",
                    color: urgency>0.6?"#e05a2b":urgency>0.35?"#f19b41":"#64b67a",
                    border: `1px solid ${urgency>0.6?"#e05a2b44":urgency>0.35?"#f19b4144":"#64b67a44"}` }}>
                    {urgency>0.6?"HIGH":urgency>0.35?"MED":"LOW"} urgency
                  </div>
                </div>
                <div style={{ display:"flex", gap:16, marginBottom:6 }}>
                  <div style={{ fontSize:18, fontWeight:800, color:"#8275ab", fontFamily:"'Roboto',sans-serif" }}>{fmt(s.total)}</div>
                  <div style={{ fontSize:11, color:"rgba(255,255,255,0.4)", alignSelf:"flex-end", marginBottom:2, fontFamily:"'Roboto Mono',monospace" }}>records</div>
                </div>
                {/* Imaging bar */}
                <div style={{ marginBottom:4 }}>
                  <div style={{ display:"flex", justifyContent:"space-between", marginBottom:3 }}>
                    <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>Imaged</span>
                    <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#64b67a" }}>{imgPct.toFixed(1)}%</span>
                  </div>
                  <div style={{ height:4, borderRadius:99, background:"rgba(255,255,255,0.06)", overflow:"hidden" }}>
                    <div style={{ width:`${imgPct}%`, height:"100%", background:"linear-gradient(90deg,#64b67a,#8275ab)", borderRadius:99, transition:"width 0.5s" }} />
                  </div>
                </div>
                {/* Gap bar */}
                <div style={{ marginBottom:10 }}>
                  <div style={{ display:"flex", justifyContent:"space-between", marginBottom:3 }}>
                    <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>Collection coverage vs potential</span>
                    <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color: gap<0.4?"#e05a2b":gap<0.7?"#f19b41":"#64b67a" }}>{(gap*100).toFixed(0)}%</span>
                  </div>
                  <div style={{ height:4, borderRadius:99, background:"rgba(255,255,255,0.06)", overflow:"hidden" }}>
                    <div style={{ width:`${gap*100}%`, height:"100%",
                      background: gap<0.4?"linear-gradient(90deg,#e05a2b,#f19b41)":"linear-gradient(90deg,#f19b41,#64b67a)",
                      borderRadius:99, transition:"width 0.5s" }} />
                  </div>
                </div>
                {/* Holding institutions */}
                {topInst.length > 0 && (
                  <div style={{ borderTop:"1px solid rgba(255,255,255,0.06)", paddingTop:8 }}>
                    <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:5 }}>Top Institutions</div>
                    {topInst.map(([inst, count]) => (
                      <div key={inst} style={{ display:"flex", justifyContent:"space-between", alignItems:"center", marginBottom:3 }}>
                        <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#8275ab", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", maxWidth:"70%" }}>{inst}</span>
                        <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", flexShrink:0 }}>{fmt(count)}</span>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      </div>

      {/* ── Annual Collection Trend ── */}
      {(() => {
        const trendRecords = selectedProv
          ? filteredRecords.filter(r => r.province === selectedProv)
          : filteredRecords;
        const yearMap = {};
        trendRecords.forEach(r => {
          const y = r.year;
          if (!y || y < 1800 || y > 2030) return;
          if (!yearMap[y]) yearMap[y] = { total:0, withImage:0 };
          yearMap[y].total++;
          if (r.hasImage) yearMap[y].withImage++;
        });
        const years = Object.keys(yearMap).map(Number).sort((a,b)=>a-b);
        if (years.length === 0) return null;
        const annualData = years.map(y => ({ year:y, ...yearMap[y], pct: yearMap[y].total>0?(yearMap[y].withImage/yearMap[y].total)*100:0 }));
        const maxTotal = Math.max(1, ...annualData.map(d=>d.total));
        const cW=700, cH=160, pL=48, pR=28, pT=14, pB=32;
        const iW=cW-pL-pR, iH=cH-pT-pB;
        const peakYear = [...annualData].sort((a,b)=>b.total-a.total)[0];
        const bestCov  = [...annualData].filter(d=>d.total>=5).sort((a,b)=>b.pct-a.pct)[0];
        return (
          <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"20px 24px" }}>
            <div style={{ display:"flex", alignItems:"center", justifyContent:"space-between", marginBottom:14 }}>
              <div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14 }}>Annual Collection Trend</div>
                <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginTop:3 }}>
                  {selectedProv ? `Filtered to ${selectedProv} · click card again to show all` : "All provinces · click a province card to filter"}
                  {filterKingdom !== "all" ? ` · ${filterKingdom} only` : ""}
                </div>
              </div>
              {selectedProv && (
                <button type="button" onClick={() => setSelectedProv(null)}
                  style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", color:"rgba(255,255,255,0.4)", borderRadius:6, padding:"4px 12px", cursor:"pointer", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                  Clear filter
                </button>
              )}
            </div>
            <svg viewBox={`0 0 ${cW} ${cH}`} style={{ width:"100%", height:"auto", overflow:"visible" }}>
              {[0,0.25,0.5,0.75,1].map(t => {
                const v = Math.round(t*maxTotal);
                const y = pT+iH*(1-t);
                return (
                  <g key={t}>
                    <line x1={pL} y1={y} x2={cW-pR} y2={y} stroke="rgba(255,255,255,0.05)" strokeWidth={1}/>
                    <text x={pL-4} y={y+4} textAnchor="end" fill="rgba(255,255,255,0.25)" fontSize={9} fontFamily="monospace">{fmt(v)}</text>
                  </g>
                );
              })}
              {annualData.map((d,i) => {
                const x  = pL + (iW/annualData.length)*i + 1;
                const bw = Math.max(1, iW/annualData.length - 1.5);
                const tH = (d.total/maxTotal)*iH;
                const iHt = (d.withImage/maxTotal)*iH;
                return (
                  <g key={d.year}>
                    <rect x={x} y={pT+iH-tH}  width={bw} height={tH}  fill="#64b67a" opacity={0.15} rx={1}/>
                    <rect x={x} y={pT+iH-iHt} width={bw} height={iHt} fill="#64b67a" opacity={0.85} rx={1}/>
                  </g>
                );
              })}
              {annualData.length > 1 && (
                <polyline
                  points={annualData.map((d,i) => {
                    const x = pL + (iW/annualData.length)*i + (iW/annualData.length)/2;
                    const y = pT + iH - (d.pct/100)*iH;
                    return `${x},${y}`;
                  }).join(" ")}
                  fill="none" stroke="#8275ab" strokeWidth={1.5} strokeLinejoin="round" opacity={0.9}/>
              )}
              {annualData.filter((_,i) => i % Math.max(1,Math.floor(annualData.length/10))===0).map(d => {
                const idx = annualData.indexOf(d);
                const x = pL + (iW/annualData.length)*idx + (iW/annualData.length)/2;
                return <text key={d.year} x={x} y={cH-4} textAnchor="middle" fill="rgba(255,255,255,0.25)" fontSize={9} fontFamily="monospace">{d.year}</text>;
              })}
            </svg>
            <div style={{ display:"flex", gap:8, marginTop:2, flexWrap:"wrap" }}>
              <div style={{ display:"flex", alignItems:"center", gap:5, fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
                <div style={{ width:12, height:8, background:"#64b67a", opacity:0.85, borderRadius:1 }}/> Imaged
              </div>
              <div style={{ display:"flex", alignItems:"center", gap:5, fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
                <div style={{ width:12, height:8, background:"#64b67a", opacity:0.15, borderRadius:1 }}/> Total
              </div>
              <div style={{ display:"flex", alignItems:"center", gap:5, fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
                <div style={{ width:20, height:2, background:"#8275ab", borderRadius:1 }}/> % imaged
              </div>
              <div style={{ marginLeft:"auto", display:"flex", gap:12 }}>
                {[
                  ["📦 Peak year", peakYear?.year, `${fmt(peakYear?.total)} records`, "#64b67a"],
                  ["✨ Best coverage", bestCov?.year, `${bestCov?.pct.toFixed(1)}% imaged`, "#8275ab"],
                ].map(([title, year, sub, col]) => year ? (
                  <div key={title} style={{ textAlign:"right" }}>
                    <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", fontFamily:"'Roboto Mono',monospace" }}>{title}</div>
                    <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:18, color:col, lineHeight:1 }}>{year}</div>
                    <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)" }}>{sub}</div>
                  </div>
                ) : null)}
              </div>
            </div>
          </div>
        );
      })()}

    </div>
  );
}


// ─── Digitisation Priority Score ─────────────────────────────────────────────
function priorityScore(inst) {
  // Weights: unimaged 45, type backlog 30, size 15, missing coords 10
  const total = inst.total || 1;
  const unimaged    = (1 - (inst.withImage / total)) * 45;
  const typeBacklog = Math.min((inst.typeCount || 0) / total, 1) * 30;
  const sizeFactor  = Math.min(total / 50000, 1) * 15;
  const noCoords    = Math.min((inst.noCoords || 0) / total, 1) * 10;
  return Math.round(unimaged + typeBacklog + sizeFactor + noCoords);
}

function urgencyBand(score) {
  if (score >= 75) return { label:"Critical", color:"#e05a2b" };
  if (score >= 50) return { label:"High",     color:"#f19b41" };
  if (score >= 25) return { label:"Medium",   color:"#8275ab" };
  return                   { label:"Low",     color:"#64b67a" };
}

function PriorityTab({ records, scanDone }) {
  const [sortKey, setSortKey] = useState("score");
  const [onlySADC, setOnlySADC] = useState(true);

  if (!scanDone) return (
    <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14 }}>
      <div style={{ fontSize:40, marginBottom:12 }}>📊</div>Load data first.
    </div>
  );

  // Build inst map with noCoords count
  const instMap = {};
  records.forEach(r => {
    const code = r.institution;
    if (!code) return;
    if (!instMap[code]) instMap[code] = { code, total:0, withImage:0, typeCount:0, noCoords:0 };
    instMap[code].total++;
    if (r.hasImage) instMap[code].withImage++;
    if (r.typeStatus) instMap[code].typeCount++;
    if (!r.hasCoords) instMap[code].noCoords++;
  });

  let insts = Object.values(instMap).filter(i => i.total >= 5);
  if (onlySADC) insts = insts.filter(i => SADC_INST_CODES.has(i.code));

  insts = insts.map(i => ({ ...i, score: priorityScore(i), band: urgencyBand(priorityScore(i)) }));
  if (sortKey === "score")   insts.sort((a,b) => b.score - a.score);
  if (sortKey === "total")   insts.sort((a,b) => b.total - a.total);
  if (sortKey === "unimaged") insts.sort((a,b) => (b.total-b.withImage) - (a.total-a.withImage));
  if (sortKey === "types")   insts.sort((a,b) => b.typeCount - a.typeCount);

  const topCritical = insts.filter(i => i.band.label === "Critical").length;
  const topHigh     = insts.filter(i => i.band.label === "High").length;

  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      {/* Summary banner */}
      <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:16, marginBottom:28 }}>
        {[
          ["Institutions", fmt(insts.length), "#f9fbfa"],
          ["Critical",     fmt(topCritical),  "#e05a2b"],
          ["High",         fmt(topHigh),      "#f19b41"],
          ["Unimaged total", fmt(insts.reduce((s,i)=>s+(i.total-i.withImage),0)), "#8275ab"],
        ].map(([label,val,col]) => (
          <div key={label} style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, padding:"18px 20px" }}>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:26, color:col }}>{val}</div>
            <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", marginTop:4, textTransform:"uppercase", letterSpacing:"0.06em" }}>{label}</div>
          </div>
        ))}
      </div>

      {/* Controls */}
      <div style={{ display:"flex", gap:10, marginBottom:18, alignItems:"center", flexWrap:"wrap" }}>
        <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)" }}>Sort by:</div>
        {[["score","Priority Score"],["total","Collection Size"],["unimaged","Unimaged Count"],["types","Type Specimens"]].map(([k,l]) => (
          <button type="button" key={k} onClick={() => setSortKey(k)}
            style={{ background:sortKey===k?"rgba(167,139,250,0.15)":"rgba(255,255,255,0.04)", border:`1px solid ${sortKey===k?"rgba(167,139,250,0.4)":"rgba(255,255,255,0.08)"}`, color:sortKey===k?"#8275ab":"rgba(255,255,255,0.45)", borderRadius:7, padding:"6px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>{l}</button>
        ))}
        <button type="button" onClick={() => setOnlySADC(v => !v)}
          style={{ marginLeft:"auto", background:onlySADC?"rgba(74,222,128,0.1)":"rgba(255,255,255,0.04)", border:`1px solid ${onlySADC?"rgba(74,222,128,0.3)":"rgba(255,255,255,0.08)"}`, color:onlySADC?"#64b67a":"rgba(255,255,255,0.4)", borderRadius:7, padding:"6px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
          {onlySADC ? "● SADC Only" : "○ All Institutions"}
        </button>
      </div>

      {/* Score explanation */}
      <div style={{ background:"rgba(167,139,250,0.05)", border:"1px solid rgba(167,139,250,0.15)", borderRadius:10, padding:"12px 18px", marginBottom:20, fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", lineHeight:1.8 }}>
        Score = <span style={{ color:"#e05a2b" }}>% unimaged × 45</span> + <span style={{ color:"#f19b41" }}>type backlog × 30</span> + <span style={{ color:"#8275ab" }}>collection size × 15</span> + <span style={{ color:"#64b67a" }}>missing coords × 10</span>
      </div>

      {/* Table */}
      <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, overflow:"hidden" }}>
        <div style={{ display:"grid", gridTemplateColumns:"2rem 1.8fr 1fr 1fr 1fr 1fr 1.2fr 1.4fr", padding:"10px 20px", borderBottom:"1px solid rgba(255,255,255,0.07)", fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.07em" }}>
          {["#","Institution","Total","Unimaged","Types","No Coords","Coverage","Priority"].map(h => <div key={h}>{h}</div>)}
        </div>
        {insts.map((inst, i) => {
          const { label, color } = inst.band;
          return (
            <div key={inst.code} style={{ display:"grid", gridTemplateColumns:"2rem 1.8fr 1fr 1fr 1fr 1fr 1.2fr 1.4fr", padding:"13px 20px", borderBottom:i<insts.length-1?"1px solid rgba(255,255,255,0.04)":"none", fontSize:13, alignItems:"center" }}
              onMouseEnter={e => e.currentTarget.style.background="rgba(255,255,255,0.02)"}
              onMouseLeave={e => e.currentTarget.style.background="transparent"}>
              <div style={{ fontSize:11, color:"rgba(255,255,255,0.25)", fontFamily:"'Roboto Mono',monospace" }}>{i+1}</div>
              <div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14 }}>{inst.code}</div>
                {INST_FULL_NAME[inst.code] && <div style={{ fontSize:11, color:"rgba(255,255,255,0.35)", marginTop:1 }}>{INST_FULL_NAME[inst.code]}</div>}
              </div>
              <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12 }}>{fmt(inst.total)}</div>
              <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#e05a2b" }}>{fmt(inst.total - inst.withImage)}</div>
              <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#f19b41" }}>{fmt(inst.typeCount)}</div>
              <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#8275ab" }}>{fmt(inst.noCoords)}</div>
              <div style={{ display:"flex", alignItems:"center", gap:8 }}>
                <div style={{ flex:1, height:5, background:"rgba(255,255,255,0.06)", borderRadius:99, overflow:"hidden" }}>
                  <div style={{ width:`${pct(inst.withImage,inst.total)}%`, height:"100%", background:"#64b67a", borderRadius:99 }} />
                </div>
                <span style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", width:38, textAlign:"right" }}>{pct(inst.withImage,inst.total)}%</span>
              </div>
              <div style={{ display:"flex", alignItems:"center", gap:10 }}>
                <div style={{ position:"relative", width:44, height:44 }}>
                  <svg viewBox="0 0 44 44" style={{ transform:"rotate(-90deg)", width:44, height:44 }}>
                    <circle cx="22" cy="22" r="18" fill="none" stroke="rgba(255,255,255,0.07)" strokeWidth="5"/>
                    <circle cx="22" cy="22" r="18" fill="none" stroke={color} strokeWidth="5"
                      strokeDasharray={`${(inst.score/100)*113.1} 113.1`} strokeLinecap="round"/>
                  </svg>
                  <div style={{ position:"absolute", inset:0, display:"flex", alignItems:"center", justifyContent:"center", fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:11, color }}>{inst.score}</div>
                </div>
                <span style={{ background:color+"22", color, border:`1px solid ${color}44`, borderRadius:6, padding:"3px 9px", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>{label}</span>
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}

// ─── Temporal Trends ──────────────────────────────────────────────────────────
function TemporalTab({ records, scanDone }) {
  const [view, setView]             = useState("annual");
  const [dateField, setDateField]   = useState("year");
  const [filterInst, setFilterInst] = useState("all");
  const [filterKingdom, setFilterKingdom] = useState("all");

  const DATE_FIELDS = [
    { id:"year",          label:"Collection Year",     desc:"Year specimen was collected (eventDate)" },
    { id:"modifiedYear",  label:"Last Modified (GBIF)", desc:"Last edit in GBIF database — unreliable for trends" },
    { id:"identifiedYear",label:"Year Identified",      desc:"Year the specimen was identified/named" },
  ];

  if (!scanDone) return (
    <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14 }}>
      <div style={{ fontSize:40, marginBottom:12 }}>📈</div>Load data first.
    </div>
  );

  const subset = records
    .filter(r => filterInst === "all" || r.institution === filterInst)
    .filter(r => filterKingdom === "all" || r.kingdom === filterKingdom);

  // Build year buckets
  const yearMap = {};
  subset.forEach(r => {
    const y = r[dateField];
    if (!y || y < 1800 || y > 2030) return;
    if (!yearMap[y]) yearMap[y] = { total:0, withImage:0 };
    yearMap[y].total++;
    if (r.hasImage) yearMap[y].withImage++;
  });

  const years = Object.keys(yearMap).map(Number).sort((a,b)=>a-b);
  const fieldLabel = DATE_FIELDS.find(f=>f.id===dateField)?.label || dateField;

  if (years.length === 0) return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      <div style={{ display:"flex", gap:6, marginBottom:20, flexWrap:"wrap" }}>
        {DATE_FIELDS.map(f => (
          <button type="button" key={f.id} onClick={() => setDateField(f.id)}
            style={{ padding:"6px 14px", borderRadius:7, border:`1px solid ${dateField===f.id?"rgba(167,139,250,0.4)":"rgba(255,255,255,0.08)"}`, background:dateField===f.id?"rgba(167,139,250,0.15)":"rgba(255,255,255,0.04)", color:dateField===f.id?"#8275ab":"rgba(255,255,255,0.45)", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}
            title={f.desc}>{f.label}</button>
        ))}
      </div>
      <div style={{ textAlign:"center", padding:"40px 0", color:"rgba(255,255,255,0.3)", fontSize:13 }}>
        <div style={{ fontSize:32, marginBottom:10 }}>📅</div>
        No data for <em>{fieldLabel}</em> in loaded records.
        {dateField === "modifiedYear" && <div style={{ marginTop:8, fontSize:12, color:"rgba(251,113,133,0.6)" }}>Note: <code>modified</code> reflects GBIF database edits, not collection or digitisation dates.</div>}
      </div>
    </div>
  );

  // Cumulative totals
  let cumTotal = 0, cumImaged = 0;
  const cumData = years.map(y => {
    cumTotal  += yearMap[y].total;
    cumImaged += yearMap[y].withImage;
    return { year:y, total:cumTotal, withImage:cumImaged, pct: cumTotal>0 ? (cumImaged/cumTotal)*100 : 0 };
  });
  const annualData = years.map(y => ({ year:y, ...yearMap[y], pct: yearMap[y].total>0 ? (yearMap[y].withImage/yearMap[y].total)*100 : 0 }));
  const data = view === "cumulative" ? cumData : annualData;

  const maxTotal = Math.max(...data.map(d => d.total));
  const chartH=260, chartW=700, padL=52, padR=36, padT=20, padB=40;
  const innerW = chartW-padL-padR;
  const innerH = chartH-padT-padB;
  const yTicks = [0,0.25,0.5,0.75,1].map(t => ({ v:Math.round(t*maxTotal), y:padT+innerH*(1-t) }));

  const allInsts    = [...new Set(records.map(r=>r.institution).filter(Boolean))].sort();
  const allKingdoms = [...new Set(records.map(r=>r.kingdom).filter(Boolean))].sort();
  const kColors = { Plantae:"#64b67a",Animalia:"#8275ab",Fungi:"#f19b41",Chromista:"#8275ab","Bacteria/Archaea":"#e05a2b",Other:"#787a7c" };
  const barColor = filterKingdom !== "all" ? (kColors[filterKingdom]||"#94a3b8") : "#64b67a";

  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      {/* Date field selector */}
      <div style={{ marginBottom:16 }}>
        <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:8 }}>Date field</div>
        <div style={{ display:"flex", gap:6, flexWrap:"wrap" }}>
          {DATE_FIELDS.map(f => (
            <button type="button" key={f.id} onClick={() => setDateField(f.id)} title={f.desc}
              style={{ padding:"6px 14px", borderRadius:7, border:`1px solid ${dateField===f.id?"rgba(167,139,250,0.4)":"rgba(255,255,255,0.08)"}`, background:dateField===f.id?"rgba(167,139,250,0.15)":"rgba(255,255,255,0.04)", color:dateField===f.id?"#8275ab":"rgba(255,255,255,0.5)", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace", transition:"all 0.15s" }}>
              {f.label}
              {f.id==="modifiedYear" && <span style={{ marginLeft:5, fontSize:10, color:"#e05a2b", opacity:0.8 }}>⚠</span>}
            </button>
          ))}
        </div>
        {dateField === "modifiedYear" && (
          <div style={{ marginTop:8, fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(251,113,133,0.6)", lineHeight:1.6 }}>
            ⚠ <code>modified</code> reflects the last time GBIF edited the record — not when it was collected or digitised. Treat with caution.
          </div>
        )}
      </div>

      {/* Filters + view toggle */}
      <div style={{ display:"flex", gap:10, marginBottom:24, flexWrap:"wrap", alignItems:"center" }}>
        <div style={{ display:"flex", gap:0, background:"rgba(255,255,255,0.05)", borderRadius:8, padding:3 }}>
          {[["annual","Annual"],["cumulative","Cumulative"]].map(([id,label]) => (
            <button type="button" key={id} onClick={() => setView(id)}
              style={{ padding:"6px 14px", borderRadius:6, border:"none", cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:11, background:view===id?"rgba(167,139,250,0.2)":"transparent", color:view===id?"#8275ab":"rgba(255,255,255,0.4)", transition:"all 0.15s" }}>{label}</button>
          ))}
        </div>
        <select value={filterInst} onChange={e=>setFilterInst(e.target.value)}
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, color:"rgba(255,255,255,0.7)", padding:"7px 12px", fontSize:12, fontFamily:"'Roboto Mono',monospace", cursor:"pointer" }}>
          <option value="all">All Institutions</option>
          {allInsts.map(c => <option key={c} value={c}>{c}{INST_FULL_NAME[c]?` — ${INST_FULL_NAME[c]}`:""}</option>)}
        </select>
        <select value={filterKingdom} onChange={e=>setFilterKingdom(e.target.value)}
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, color:"rgba(255,255,255,0.7)", padding:"7px 12px", fontSize:12, fontFamily:"'Roboto Mono',monospace", cursor:"pointer" }}>
          <option value="all">All Kingdoms</option>
          {allKingdoms.map(k => <option key={k} value={k}>{k}</option>)}
        </select>
        <span style={{ marginLeft:"auto", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
          {fmt(subset.length)} records · {years.length} years
        </span>
      </div>

      {/* Chart */}
      <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:14, padding:"24px", marginBottom:24, overflowX:"auto" }}>
        <div style={{ fontSize:13, fontFamily:"'Roboto',sans-serif", fontWeight:700, marginBottom:4 }}>
          {view === "annual" ? `Records per Year — ${fieldLabel}` : `Cumulative Records — ${fieldLabel}`}
        </div>
        <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginBottom:16 }}>
          Bars = records · <span style={{ color:"#8275ab" }}>purple line = % imaged</span>
        </div>
        <svg viewBox={`0 0 ${chartW} ${chartH}`} style={{ width:"100%", minWidth:500, height:"auto", overflow:"visible" }}>
          {yTicks.map(t => (
            <g key={t.v}>
              <line x1={padL} y1={t.y} x2={chartW-padR} y2={t.y} stroke="rgba(255,255,255,0.06)" strokeWidth={1}/>
              <text x={padL-6} y={t.y+4} textAnchor="end" fill="rgba(255,255,255,0.3)" fontSize={10} fontFamily="monospace">{fmt(t.v)}</text>
            </g>
          ))}
          {data.map((d,i) => {
            const x   = padL + (innerW/data.length)*i + 1;
            const bw  = Math.max(1, innerW/data.length - 2);
            const tH  = (d.total/maxTotal)*innerH;
            const iH  = (d.withImage/maxTotal)*innerH;
            return (
              <g key={d.year}>
                <rect x={x} y={padT+innerH-tH} width={bw} height={tH} fill={barColor} opacity={0.2} rx={1}/>
                <rect x={x} y={padT+innerH-iH} width={bw} height={iH} fill={barColor} opacity={0.85} rx={1}/>
              </g>
            );
          })}
          {data.length > 1 && (
            <polyline
              points={data.map((d,i) => {
                const x = padL + (innerW/data.length)*i + (innerW/data.length)/2;
                const y = padT + innerH - (d.pct/100)*innerH;
                return `${x},${y}`;
              }).join(" ")}
              fill="none" stroke="#8275ab" strokeWidth={2} strokeLinejoin="round" opacity={0.9}/>
          )}
          {data.filter((_,i) => i % Math.max(1, Math.floor(data.length/12)) === 0).map(d => {
            const idx = data.indexOf(d);
            const x   = padL + (innerW/data.length)*idx + (innerW/data.length)/2;
            return <text key={d.year} x={x} y={chartH-8} textAnchor="middle" fill="rgba(255,255,255,0.3)" fontSize={10} fontFamily="monospace">{d.year}</text>;
          })}
          <text x={chartW-padR+4} y={padT+4}          fill="rgba(167,139,250,0.6)" fontSize={10} fontFamily="monospace">100%</text>
          <text x={chartW-padR+4} y={padT+innerH/2+4} fill="rgba(167,139,250,0.6)" fontSize={10} fontFamily="monospace">50%</text>
          <text x={chartW-padR+4} y={padT+innerH+4}   fill="rgba(167,139,250,0.6)" fontSize={10} fontFamily="monospace">0%</text>
        </svg>
        <div style={{ display:"flex", gap:20, marginTop:12, fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)" }}>
          <span><span style={{ display:"inline-block", width:12, height:12, background:barColor, opacity:0.85, borderRadius:2, verticalAlign:"middle", marginRight:5 }}/>Imaged</span>
          <span><span style={{ display:"inline-block", width:12, height:12, background:barColor, opacity:0.2,  borderRadius:2, verticalAlign:"middle", marginRight:5 }}/>Total</span>
          <span><span style={{ display:"inline-block", width:24, height:2, background:"#8275ab", verticalAlign:"middle", marginRight:5 }}/>% Coverage</span>
        </div>
      </div>

      {/* Callout cards */}
      <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:16 }}>
        {(() => {
          const peakTotal  = [...annualData].sort((a,b)=>b.total-a.total)[0];
          const peakImaged = [...annualData].sort((a,b)=>b.withImage-a.withImage)[0];
          const peakPct    = [...annualData].filter(d=>d.total>=10).sort((a,b)=>b.pct-a.pct)[0];
          return [
            ["📦 Peak Year (Records)", peakTotal?.year,  fmt(peakTotal?.total)+" records",     "#64b67a"],
            ["🖼 Peak Year (Imaged)",  peakImaged?.year, fmt(peakImaged?.withImage)+" imaged", "#8275ab"],
            ["✨ Best Coverage Year",  peakPct?.year,    peakPct?.pct.toFixed(1)+"%",          "#8275ab"],
          ].map(([title,year,sub,col]) => (
            <div key={title} style={{ background:"rgba(255,255,255,0.02)", border:`1px solid ${col}22`, borderRadius:12, padding:"18px 20px" }}>
              <div style={{ fontSize:12, color:"rgba(255,255,255,0.4)", marginBottom:8 }}>{title}</div>
              <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:32, color:col, lineHeight:1 }}>{year||"—"}</div>
              <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", marginTop:6 }}>{sub}</div>
            </div>
          ));
        })()}
      </div>
    </div>
  );
}


// ─── Digitisation Tracker ────────────────────────────────────────────────────
const VOUCHER_TABLE  = "inventory";
const ARCHIVAL_TABLE = "inventory_atom";
const TEMPLATE_SHEET_URL = "https://docs.google.com/spreadsheets/d/13Ib7VQZi2eHHJPONTn-dvgIu0cpoTWPURzODhY54tJA/export?format=csv&gid=1202363034";

function parseSheetCSV(text) {
  const lines = text.split(/\r?\n/).filter(l => l.trim());
  if (lines.length < 2) return [];
  const headers = lines[0].split(",").map(h => h.replace(/^"|"$/g, "").trim());
  return lines.slice(1).map(line => {
    const vals = line.split(",").map(v => v.replace(/^"|"$/g, "").trim());
    const obj = {};
    headers.forEach((h, i) => { obj[h] = vals[i] ?? ""; });
    return obj;
  });
}

const STORAGE_CATEGORIES = [
  { key: "Working Drive",            label: "Working Drive",       color: "#4a9eff" },
  { key: "Mirror Drive",             label: "Mirror Drive",        color: "#64b67a" },
  { key: "Mirror RAID a.k.a Suzie", label: "Mirror RAID (Suzie)", color: "#64b67a" },
  { key: "NAS Storage Repository",  label: "NAS Storage",         color: "#f0a030" },
  { key: "Collection Copy",         label: "Collection Copy",     color: "#ab8adc" },
  { key: "Archival Copy",           label: "Archival Copy",       color: "#e87070" },
];

const supabase = createClient(
  import.meta.env.VITE_SUPABASE_URL,
  import.meta.env.VITE_SUPABASE_ANON_KEY
);

// ── Asset-level metadata scoring (fields on each digitisation row) ────────────
const ASSET_CORE_FIELDS = ["identifier", "type", "format", "creator", "license", "rightsHolder"];
const ASSET_EXT_FIELDS  = ["description", "created", "publisher", "references", "gbifIdentifier"];

// Score a specimen by checking whether each field is filled in any of its rows.
function scoreAssetMetadata(specimen) {
  const rows = specimen.rows || [];
  if (rows.length === 0) return null;
  const has = f => rows.some(r => r[f] && r[f].trim());
  const coreScore = ASSET_CORE_FIELDS.filter(has).length;
  const extScore  = ASSET_EXT_FIELDS.filter(has).length;
  const total  = ASSET_CORE_FIELDS.length + ASSET_EXT_FIELDS.length;
  const filled = coreScore + extScore;
  const pct    = Math.round((filled / total) * 100);
  let status;
  if (filled === 0)                                  status = "not_started";
  else if (coreScore < ASSET_CORE_FIELDS.length)     status = "in_progress";
  else if (pct < 80)                                 status = "partial";
  else if (pct < 100)                                status = "nearly_complete";
  else                                               status = "complete";
  return { pct, filled, total, coreScore, coreTotal: ASSET_CORE_FIELDS.length, status };
}

// Core fields must all be filled to pass the baseline; extended fields add depth.
const METADATA_CORE_FIELDS = [
  "title", "description", "creator", "license", "rights",
  "institutions", "primaryContactName", "primaryContactEmail",
];
const METADATA_EXTENDED_FIELDS = [
  "doi", "url", "publicShortDescription", "publicDescription",
  "technicalDescription", "dataQualityDescription", "methodsDescription",
  "purpose", "citation",
];

const METADATA_STATUS_META = {
  not_started:      { label: "Not Started",     color: "#94a3b8", icon: "○" },
  in_progress:      { label: "In Progress",     color: "#f19b41", icon: "◑" },
  partial:          { label: "Partial",          color: "#60a5fa", icon: "◑" },
  nearly_complete:  { label: "Nearly Complete",  color: "#a3e635", icon: "◕" },
  complete:         { label: "Complete",         color: "#64b67a", icon: "●" },
};

function scoreMetadata(row) {
  if (!row) return null; // collection not in template at all
  const coreScore = METADATA_CORE_FIELDS.filter(f => row[f] && row[f].trim()).length;
  const extScore  = METADATA_EXTENDED_FIELDS.filter(f => row[f] && row[f].trim()).length;
  const total     = METADATA_CORE_FIELDS.length + METADATA_EXTENDED_FIELDS.length;
  const filled    = coreScore + extScore;
  const pct       = Math.round((filled / total) * 100);
  let status;
  if (filled === 0)                                   status = "not_started";
  else if (coreScore < METADATA_CORE_FIELDS.length)  status = "in_progress";
  else if (pct < 80)                                  status = "partial";
  else if (pct < 100)                                 status = "nearly_complete";
  else                                                status = "complete";
  return { pct, filled, total, coreScore, coreTotal: METADATA_CORE_FIELDS.length, status };
}


function getCatalogueNumber(title) {
  if (!title) return null;
  // Strip leading dots/underscores/spaces (macOS "._" hidden files, etc.)
  const clean = title.replace(/^[.\s_]+/, "");
  const part = clean.split("_")[0].trim();
  return part || null;
}

// Normalize a catalogue number for fuzzy matching: strip non-alphanumeric, lowercase.
// e.g. "SAM-HYM-A123456" → "samhyma123456"
function normalizeCatNum(s) {
  return s ? s.replace(/[^a-z0-9]/gi, "").toLowerCase() : "";
}

function getFileExt(title) {
  if (!title) return "";
  const parts = title.split(".");
  return parts.length > 1 ? parts[parts.length - 1].toLowerCase() : "";
}

const IMG_EXTS  = new Set(["tif","tiff","jpg","jpeg","png","cr2","nef","dng","bmp"]);
const PDF_EXTS  = new Set(["pdf"]);
const CSV_EXTS  = new Set(["csv","tsv"]);

function classifyAsset(title, type, format) {
  const ext = getFileExt(title);
  if (IMG_EXTS.has(ext))  return "image";
  if (PDF_EXTS.has(ext))  return "pdf";
  if (CSV_EXTS.has(ext))  return "csv";
  const t = (type || "").toLowerCase();
  if (t === "stillimage" || t === "image") return "image";
  const f = (format || "").toLowerCase();
  if (f.startsWith("image/"))       return "image";
  if (f === "application/pdf")      return "pdf";
  return "other";
}

function countUnique(arr) {
  return new Set(arr.map(r => r.title)).size;
}

function buildBundles(rows) {
  const collections = {};
  const seenKeys = new Set();
  rows.forEach(row => {
    const dedupKey = [
      row.datasetID, row.title, row.type, row.format,
      row.identifier, row.scanType, row._source, row.assetCategory,
    ].join("||");
    if (seenKeys.has(dedupKey)) return;
    seenKeys.add(dedupKey);

    const dsID  = (row.datasetID || "Unknown Dataset").trim();
    const title = row.title || "";
    const cat   = (row.assetCategory || "").toLowerCase();

    if (!collections[dsID]) {
      collections[dsID] = {
        id: dsID,
        csvs: [],
        specimens: {},
        archivalDocs: [],
        gbifPublished: false,
      };
    }
    const col = collections[dsID];

    // assetCategory-first routing
    if (cat && cat.endsWith("_metadata")) {
      // Any *_metadata category → metadata file, regardless of source table
      col.csvs.push(row);
    } else if (row._source === "archival") {
      // Archival source table (inventory_atom) → archival document
      col.archivalDocs.push(row);
    } else {
      // Voucher/specimen source — split images vs PDFs by classifyAsset
      const catNum    = getCatalogueNumber(title);
      const assetKind = classifyAsset(title, row.type, row.format);
      if (catNum) {
        if (!col.specimens[catNum]) {
          col.specimens[catNum] = { catNum, images: [], pdfs: [], others: [], rows: [] };
        }
        const s = col.specimens[catNum];
        if (assetKind === "image")    s.images.push(row);
        else if (assetKind === "pdf") s.pdfs.push(row);
        else                          s.others.push(row);
        s.rows.push(row);
      } else if (!cat && assetKind === "csv") {
        // Fallback for legacy rows with no assetCategory: extension-based csv detection
        col.csvs.push(row);
      }
    }
    if (row.gbifIdentifier && row.gbifIdentifier.length > 0) {
      col.gbifPublished = true;
    }
  });
  return collections;
}

function bundleStatus(col) {
  const hasSpecimens = Object.keys(col.specimens).length > 0;
  const hasCSV       = col.csvs.length > 0;
  const hasArchival  = (col.archivalDocs || []).length > 0;
  const hasContent   = hasSpecimens || hasArchival;
  if (hasContent && hasCSV)                     return "complete";
  if (hasSpecimens && !hasCSV)                  return "missing_csv";
  if (!hasContent && hasCSV)                    return "missing_assets";
  if (hasArchival && !hasSpecimens && !hasCSV)  return "archival";
  return "incomplete";
}

const STATUS_META = {
  complete:        { label:"Complete",       color:"#64b67a", icon:"✓" },
  missing_csv:     { label:"Missing CSV",    color:"#f19b41", icon:"⚠" },
  missing_assets:  { label:"Missing Assets", color:"#e05a2b", icon:"✗" },
  archival:        { label:"Archival",       color:"#8275ab", icon:"▤" },
  incomplete:      { label:"Incomplete",     color:"#94a3b8", icon:"○" },
};

function DigitisationTrackerTab({ gbifRecords = [] }) {
  const [rows,        setRows       ] = useState([]);
  const [loading,     setLoading    ] = useState(false);
  const [error,       setError      ] = useState(null);
  const [lastFetched, setLastFetched] = useState(null);
  const [filterDS,    setFilterDS   ] = useState("all");
  const [filterWF,    setFilterWF   ] = useState("all");   // "all"|"specimen"|"archival"
  const [filterSt,    setFilterSt   ] = useState("all");   // "all"|status key
  const [search,      setSearch     ] = useState("");
  const [expandedDS,    setExpandedDS   ] = useState({});
  const [expandedSet,   setExpandedSet  ] = useState(null);
  const [templateRows,  setTemplateRows ] = useState([]);

  // Build a normalized catalogue-number → gbifKey map from loaded GBIF records.
  // normalizeCatNum strips non-alphanumeric chars and lowercases so minor format
  // differences (dashes, spaces, case) are ignored.
  const gbifIndex = useMemo(() => {
    const map = new Map();
    gbifRecords.forEach(r => {
      if (r.catNum && r.catNum !== "—") {
        const key = normalizeCatNum(r.catNum);
        if (key && !map.has(key)) map.set(key, r.gbifKey || r.key);
      }
    });
    return map;
  }, [gbifRecords]);

  // Index dataset_template rows by datasetID for O(1) lookup per collection.
  const templateIndex = useMemo(() => {
    const map = new Map();
    templateRows.forEach(r => {
      if (r.datasetID && r.datasetID.trim()) map.set(r.datasetID.trim(), r);
    });
    return map;
  }, [templateRows]);

  async function fetchSheet() {
    setLoading(true); setError(null);
    try {
      const fetchAll = async (table) => {
        let rows = [], from = 0;
        const PAGE = 1000;
        while (true) {
          const { data, error } = await supabase.from(table).select("*").range(from, from + PAGE - 1);
          if (error) throw new Error(`${table}: ${error.message}`);
          if (!data || data.length === 0) break;
          rows = rows.concat(data);
          if (data.length < PAGE) break;
          from += PAGE;
        }
        return rows;
      };

      const [voucherRows, atomRows, tmplText] = await Promise.all([
        fetchAll(VOUCHER_TABLE),
        fetchAll(ARCHIVAL_TABLE),
        fetch(TEMPLATE_SHEET_URL).then(r => r.text()),
      ]);

      const tagged = [
        ...voucherRows.map(r => ({ ...r, _source: "voucher" })),
        ...atomRows.map(r => ({ ...r, _source: "archival" })),
      ];

      setRows(tagged);
      setTemplateRows(parseSheetCSV(tmplText));
      setLastFetched(new Date());
    } catch(e) {
      setError(e.message);
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => { fetchSheet(); }, []);

  // collections is the top-level map: datasetID → collection object
  const collections = useMemo(() => buildBundles(rows), [rows]);
  const allDS        = Object.keys(collections).sort();

  // Enrich each collection with its computed status
  const allCollections = useMemo(() =>
    Object.values(collections).map(col => ({ ...col, status: bundleStatus(col) })),
  [collections]);

  const stats = useMemo(() => {
    const allSpecimens   = allCollections.flatMap(col => Object.values(col.specimens));
    const totalSpecimens = allSpecimens.length;
    const totalArchival  = allCollections.reduce((n, col) => n + (col.archivalDocs || []).length, 0);
    const onGbif = gbifIndex.size > 0
      ? allSpecimens.filter(s => gbifIndex.has(normalizeCatNum(s.catNum))).length
      : null;
    return {
      total:         allCollections.length,
      complete:      allCollections.filter(c => c.status === "complete").length,
      missingCSV:    allCollections.filter(c => c.status === "missing_csv").length,
      missingAssets: allCollections.filter(c => c.status === "missing_assets").length,
      archival:      allCollections.filter(c => c.status === "archival").length,
      totalSpecimens,
      totalArchival,
      published:     allCollections.filter(c => c.gbifPublished).length,
      onGbif,
    };
  }, [allCollections, gbifIndex]);

  // Filter collections by dataset, workflow type, status, and search
  const filteredCollections = useMemo(() => allCollections.filter(col => {
    if (filterDS !== "all" && col.id !== filterDS) return false;
    if (filterSt !== "all" && col.status !== filterSt) return false;
    if (filterWF === "specimen" && Object.keys(col.specimens).length === 0) return false;
    if (filterWF === "archival" && (col.archivalDocs || []).length === 0) return false;
    if (search) {
      const q = search.toLowerCase();
      const matchSpecimen = Object.keys(col.specimens).some(c => c.toLowerCase().includes(q));
      const matchArchival = (col.archivalDocs || []).some(r => (r.title || "").toLowerCase().includes(q));
      const matchDS = col.id.toLowerCase().includes(q);
      if (!matchSpecimen && !matchArchival && !matchDS) return false;
    }
    return true;
  }), [allCollections, filterDS, filterSt, filterWF, search]);

  const completionPct = stats.total > 0 ? ((stats.complete / stats.total) * 100).toFixed(1) : "0";

  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>

      {/* ── Header row ── */}
      <div style={{ display:"flex", alignItems:"center", justifyContent:"space-between", marginBottom:24 }}>
        <div>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:20 }}>Digitisation Tracker</div>
          <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginTop:3 }}>
            Vouchers + Archival · {lastFetched ? `Last synced ${lastFetched.toLocaleTimeString()}` : "Loading…"}
          </div>
        </div>
        <button type="button" onClick={fetchSheet} disabled={loading}
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.12)", color:"rgba(255,255,255,0.7)", borderRadius:8, padding:"8px 18px", cursor:loading?"not-allowed":"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace", display:"flex", alignItems:"center", gap:8, opacity:loading?0.5:1 }}>
          {loading ? "⏳ Syncing…" : "↻ Refresh"}
        </button>
      </div>

      {error && (
        <div style={{ background:"rgba(251,113,133,0.08)", border:"1px solid rgba(251,113,133,0.3)", borderRadius:10, padding:"12px 18px", marginBottom:20, fontSize:13, color:"#e05a2b", fontFamily:"'Roboto Mono',monospace" }}>
          ✗ Failed to load data: {error}
        </div>
      )}

      {/* ── Summary stat cards ── */}
      <div style={{ display:"grid", gridTemplateColumns:"repeat(6,1fr)", gap:14, marginBottom:24 }}>
        {[
          { icon:"📁", label:"Collections",      val:stats.total,          color:"#f9fbfa" },
          { icon:"✅", label:"Complete Bundles", val:stats.complete,       color:"#64b67a" },
          { icon:"🔬", label:"Total Specimens",  val:stats.totalSpecimens, color:"#8275ab" },
          { icon:"▤",  label:"Archival Docs",    val:stats.totalArchival,  color:"#8275ab" },
          { icon:"⚠️", label:"Missing CSV",      val:stats.missingCSV,    color:"#f19b41" },
          { icon:"🌐", label:"Found on GBIF",    val:stats.onGbif,         color:"#4aade8", noData: stats.onGbif === null },
        ].map(({ icon, label, val, color, noData }) => (
          <div key={label} style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, padding:"18px 20px" }}>
            <div style={{ fontSize:20, marginBottom:6 }}>{icon}</div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:26, color: noData ? "rgba(255,255,255,0.2)" : color }}>
              {noData ? "—" : val}
            </div>
            <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", marginTop:3, textTransform:"uppercase", letterSpacing:"0.06em" }}>
              {label}{noData ? <span style={{ display:"block", fontSize:9, marginTop:2, color:"rgba(255,255,255,0.2)" }}>Load GBIF data first</span> : null}
            </div>
          </div>
        ))}
      </div>

      {/* ── Workflow split + overall progress ── */}
      <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:16, marginBottom:24 }}>
        {/* Overall completion */}
        <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, padding:"20px 24px" }}>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:14 }}>Overall Bundle Completion</div>
          <div style={{ display:"flex", alignItems:"flex-end", gap:10, marginBottom:10 }}>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:42, color:"#64b67a", lineHeight:1 }}>{completionPct}</div>
            <div style={{ fontSize:18, color:"rgba(74,222,128,0.6)", marginBottom:4 }}>%</div>
            <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", marginBottom:6 }}>{stats.complete} / {stats.total} collections</div>
          </div>
          <div style={{ height:8, background:"rgba(255,255,255,0.06)", borderRadius:99, overflow:"hidden" }}>
            <div style={{ width:`${completionPct}%`, height:"100%", background:"linear-gradient(90deg,#64b67a,#64b67a)", borderRadius:99, transition:"width 0.6s ease" }} />
          </div>
          {/* Status breakdown bar */}
          <div style={{ display:"flex", gap:2, marginTop:8, height:5, borderRadius:99, overflow:"hidden" }}>
            {Object.entries(STATUS_META).map(([key, meta]) => {
              const count = allCollections.filter(s => s.status === key).length;
              const w = stats.total > 0 ? (count / stats.total) * 100 : 0;
              return w > 0 ? <div key={key} style={{ width:`${w}%`, background:meta.color, opacity:0.8 }} title={`${meta.label}: ${count}`} /> : null;
            })}
          </div>
          <div style={{ display:"flex", gap:14, marginTop:10, flexWrap:"wrap" }}>
            {Object.entries(STATUS_META).map(([key, meta]) => {
              const count = allCollections.filter(s => s.status === key).length;
              if (count === 0) return null;
              return (
                <div key={key} style={{ display:"flex", alignItems:"center", gap:5, fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                  <div style={{ width:8, height:8, borderRadius:2, background:meta.color }} />
                  <span style={{ color:"rgba(255,255,255,0.45)" }}>{meta.label}</span>
                  <span style={{ color:meta.color }}>{count}</span>
                </div>
              );
            })}
          </div>
        </div>

        {/* Workflow split */}
        <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, padding:"20px 24px" }}>
          <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:14, marginBottom:16 }}>Workflow Split</div>
          {allCollections.map((col, i) => {
            const specimenCount = Object.keys(col.specimens).length;
            const imageCount    = Object.values(col.specimens).reduce((s,sp) => s + sp.images.length, 0);
            const archivalCount = (col.archivalDocs || []).length;
            const isArchivalOnly = col.status === "archival";
            const sm            = STATUS_META[col.status];
            const col_color     = PALETTE[i % PALETTE.length];
            const meta          = scoreMetadata(templateIndex.get(col.id));
            const msm           = meta ? METADATA_STATUS_META[meta.status] : null;
            const barWidth      = isArchivalOnly
              ? (stats.totalArchival > 0 ? (archivalCount / stats.totalArchival) * 100 : 0)
              : (stats.totalSpecimens > 0 ? (specimenCount / stats.totalSpecimens) * 100 : 0);
            return (
              <div key={col.id} style={{ display:"flex", alignItems:"center", gap:14, marginBottom:14 }}>
                <div style={{ fontSize:22 }}>📁</div>
                <div style={{ flex:1 }}>
                  <div style={{ display:"flex", justifyContent:"space-between", marginBottom:4 }}>
                    <span style={{ fontSize:13, fontWeight:600, fontFamily:"'Roboto',sans-serif" }}>{col.id}</span>
                    <span style={{ background:`${sm.color}20`, color:sm.color, border:`1px solid ${sm.color}44`, borderRadius:5, padding:"1px 8px", fontSize:10, fontFamily:"'Roboto Mono',monospace" }}>{sm.icon} {sm.label}</span>
                  </div>
                  <div style={{ height:5, background:"rgba(255,255,255,0.06)", borderRadius:99, overflow:"hidden", marginBottom:4 }}>
                    <div style={{ width:`${barWidth}%`, height:"100%", background:col_color, borderRadius:99, opacity:0.8 }} />
                  </div>
                  <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", display:"flex", gap:10, flexWrap:"wrap", alignItems:"center" }}>
                    {isArchivalOnly
                      ? <span>{archivalCount} document{archivalCount !== 1 ? "s" : ""}</span>
                      : (<><span>{specimenCount} specimen{specimenCount !== 1 ? "s" : ""}</span><span>{imageCount} image{imageCount !== 1 ? "s" : ""}</span></>)
                    }
                    <span style={{ marginLeft:4 }}>
                      {meta ? (
                        <span title={`Dataset metadata: ${meta.filled}/${meta.total} fields filled (${meta.pct}%)`}
                          style={{ color: msm.color }}>
                          {msm.icon} Metadata {msm.label} ({meta.pct}%)
                        </span>
                      ) : (
                        <span style={{ color:"rgba(255,255,255,0.2)" }}>○ Metadata not started</span>
                      )}
                    </span>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      </div>

      {/* ── Filters ── */}
      <div style={{ display:"flex", gap:10, marginBottom:20, flexWrap:"wrap", alignItems:"center" }}>
        <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search catalogue number…"
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, padding:"8px 14px", color:"#f9fbfa", fontSize:12, fontFamily:"'Roboto Mono',monospace", width:240 }} />

        {/* Dataset filter */}
        <select value={filterDS} onChange={e => setFilterDS(e.target.value)}
          style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, color:"rgba(255,255,255,0.7)", padding:"8px 12px", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
          <option value="all">All Collections</option>
          {allDS.map(d => <option key={d} value={d}>{d}</option>)}
        </select>

        {/* Status filter */}
        <div style={{ display:"flex", gap:0, background:"rgba(255,255,255,0.05)", borderRadius:8, padding:3 }}>
          {[["all","All"], ...Object.entries(STATUS_META).map(([k,m]) => [k, m.label])].map(([v,l]) => {
            const col = v === "all" ? "#f9fbfa" : STATUS_META[v]?.color;
            return (
              <button type="button" key={v} onClick={() => setFilterSt(v)}
                style={{ padding:"5px 12px", borderRadius:6, border:"none", cursor:"pointer", fontFamily:"'Roboto Mono',monospace", fontSize:11, background:filterSt===v?`${col}22`:"transparent", color:filterSt===v?col:"rgba(255,255,255,0.4)", transition:"all 0.15s" }}>{l}</button>
            );
          })}
        </div>

        <span style={{ marginLeft:"auto", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>
          {filteredCollections.length} of {allCollections.length} collections
        </span>
      </div>

      {/* ── Dataset accordions ── */}
      {loading && rows.length === 0 ? (
        <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14 }}>
          <div style={{ fontSize:36, marginBottom:12 }}>⏳</div>Loading sheet data…
        </div>
      ) : filteredCollections.length === 0 ? (
        <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:13 }}>
          <div style={{ fontSize:36, marginBottom:12 }}>🔍</div>No collections match the current filters.
        </div>
      ) : (
        <div style={{ display:"flex", flexDirection:"column", gap:12 }}>
          {filteredCollections.map((col, ci) => {
            const colOpen       = expandedDS[col.id] === true; // default collapsed
            const specimenList  = Object.values(col.specimens).sort((a,b) => a.catNum.localeCompare(b.catNum));
            const sm            = STATUS_META[col.status];
            const totalImages   = specimenList.reduce((s,sp) => s + sp.images.length, 0);
            const totalPdfs     = specimenList.reduce((s,sp) => s + sp.pdfs.length, 0);
            const archivalCount = (col.archivalDocs || []).length;
            const meta          = scoreMetadata(templateIndex.get(col.id));
            const msm           = meta ? METADATA_STATUS_META[meta.status] : METADATA_STATUS_META.not_started;
            return (
              <div key={col.id} style={{ border:`1px solid ${sm.color}33`, borderRadius:12, overflow:"hidden" }}>
                {/* Collection header */}
                <div onClick={() => setExpandedDS(p => ({ ...p, [col.id]: !colOpen }))}
                  style={{ display:"flex", alignItems:"center", gap:14, padding:"16px 22px", cursor:"pointer", background:"rgba(255,255,255,0.03)" }}
                  onMouseEnter={e => e.currentTarget.style.background="rgba(255,255,255,0.055)"}
                  onMouseLeave={e => e.currentTarget.style.background="rgba(255,255,255,0.03)"}>
                  <span style={{ fontSize:12, color:"rgba(255,255,255,0.35)", transition:"transform 0.2s", transform:colOpen?"rotate(90deg)":"rotate(0deg)", display:"inline-block" }}>▶</span>
                  <span style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:16 }}>{col.id}</span>
                  <div style={{ flex:1, height:1, background:"rgba(255,255,255,0.06)" }} />
                  <div style={{ display:"flex", alignItems:"center", gap:10, fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
                    {specimenList.length > 0 && <span style={{ color:"rgba(255,255,255,0.35)" }}>🔬 {specimenList.length} specimen{specimenList.length !== 1 ? "s" : ""}</span>}
                    {archivalCount > 0 && <span style={{ color:"#8275ab" }}>▤ {archivalCount} document{archivalCount !== 1 ? "s" : ""}</span>}
                    {totalImages > 0 && <span style={{ color:"rgba(255,255,255,0.35)" }}>🖼 {totalImages} image{totalImages !== 1 ? "s" : ""}</span>}
                    {totalPdfs > 0 && <span style={{ color:"rgba(255,255,255,0.35)" }}>📄 {totalPdfs} PDF{totalPdfs !== 1 ? "s" : ""}</span>}
                    {col.csvs?.length > 0 && <span style={{ color:"rgba(255,255,255,0.35)" }}>📋 {col.csvs.length} CSV{col.csvs.length !== 1 ? "s" : ""}</span>}
                    <span title={meta ? `Dataset metadata: ${meta.filled}/${meta.total} fields filled (${meta.pct}%)` : "Not in dataset_template yet"}
                      style={{ background:`${msm.color}18`, color:msm.color, border:`1px solid ${msm.color}44`, borderRadius:6, padding:"2px 10px", fontSize:11 }}>
                      {msm.icon} {meta ? `Metadata ${msm.label} ${meta.pct}%` : "Metadata not started"}
                    </span>
                    <span style={{ background:`${sm.color}20`, color:sm.color, border:`1px solid ${sm.color}44`, borderRadius:6, padding:"2px 10px", fontSize:11 }}>
                      {sm.icon} {sm.label}
                    </span>
                  </div>
                </div>

                {/* Specimen rows */}
                {colOpen && (
                  <div>
                    {/* Dataset metadata completeness breakdown */}
                    {(() => {
                      const tmplRow = templateIndex.get(col.id);
                      const CORE_LABELS = {
                        title:                "Title",
                        description:          "Description",
                        creator:              "Creator",
                        license:              "Licence",
                        rights:               "Rights",
                        institutions:         "Institution(s)",
                        primaryContactName:   "Primary Contact",
                        primaryContactEmail:  "Contact Email",
                      };
                      const EXT_LABELS = {
                        doi:                      "DOI",
                        url:                      "URL",
                        publicShortDescription:   "Short Description",
                        publicDescription:        "Public Description",
                        technicalDescription:     "Technical Description",
                        dataQualityDescription:   "Data Quality Notes",
                        methodsDescription:       "Methods",
                        purpose:                  "Purpose",
                        citation:                 "Citation",
                      };
                      const renderField = (key, label, row) => {
                        const val = row?.[key]?.trim() || "";
                        const filled = !!val;
                        return (
                          <div key={key} style={{ display:"flex", alignItems:"flex-start", gap:6, padding:"4px 0", borderBottom:"1px solid rgba(255,255,255,0.04)" }}>
                            <span style={{ color: filled ? "#64b67a" : "rgba(255,255,255,0.18)", fontSize:11, flexShrink:0, marginTop:1 }}>{filled ? "✓" : "✗"}</span>
                            <div style={{ flex:1, minWidth:0 }}>
                              <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.28)", textTransform:"uppercase", letterSpacing:"0.07em" }}>{label}</div>
                              {filled && (
                                <div style={{ fontSize:11, color:"rgba(255,255,255,0.55)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", marginTop:1 }} title={val}>{val}</div>
                              )}
                            </div>
                          </div>
                        );
                      };
                      return (
                        <div style={{ padding:"14px 22px", background:"rgba(0,0,0,0.25)", borderBottom:"1px solid rgba(255,255,255,0.07)" }}>
                          <div style={{ display:"flex", alignItems:"center", justifyContent:"space-between", marginBottom:10 }}>
                            <div style={{ fontSize:11, fontFamily:"'Roboto',sans-serif", fontWeight:700, color:"rgba(255,255,255,0.6)" }}>Dataset Metadata</div>
                            {!tmplRow && (
                              <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#f19b41" }}>
                                ✗ Not found in dataset_template tab — add a row with datasetID = "{col.id}"
                              </div>
                            )}
                          </div>
                          <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:"0 32px" }}>
                            <div>
                              <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:6 }}>Core fields</div>
                              {Object.entries(CORE_LABELS).map(([k, l]) => renderField(k, l, tmplRow))}
                            </div>
                            <div>
                              <div style={{ fontSize:9, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:6 }}>Extended fields</div>
                              {Object.entries(EXT_LABELS).map(([k, l]) => renderField(k, l, tmplRow))}
                            </div>
                          </div>
                        </div>
                      );
                    })()}

                    {/* Column headers — specimens only */}
                    {specimenList.length > 0 && (
                      <div style={{ display:"grid", gridTemplateColumns:"1.6fr 0.6fr 0.6fr 0.7fr 0.9fr 0.8fr", padding:"8px 22px", borderBottom:"1px solid rgba(255,255,255,0.06)", fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.25)", textTransform:"uppercase", letterSpacing:"0.07em", background:"rgba(0,0,0,0.15)" }}>
                        {["Catalogue No.","Images","PDFs","On GBIF","Asset Meta","Files"].map(h => <div key={h}>{h}</div>)}
                      </div>
                    )}

                    {specimenList.length > 0 && specimenList.map((s, i) => {
                      const isOpen = expandedSet === `${col.id}:${s.catNum}`;
                      return (
                        <div key={s.catNum + i}>
                          <div onClick={() => setExpandedSet(isOpen ? null : `${col.id}:${s.catNum}`)}
                            style={{ display:"grid", gridTemplateColumns:"1.6fr 0.6fr 0.6fr 0.7fr 0.9fr 0.8fr", padding:"10px 22px", borderBottom: i < specimenList.length-1 ? "1px solid rgba(255,255,255,0.04)" : "none", fontSize:12, cursor:"pointer", background:isOpen?"rgba(255,255,255,0.03)":"transparent", alignItems:"center" }}
                            onMouseEnter={e => { if(!isOpen) e.currentTarget.style.background="rgba(255,255,255,0.02)"; }}
                            onMouseLeave={e => { if(!isOpen) e.currentTarget.style.background="transparent"; }}>
                            <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#8275ab", fontWeight:600 }}>{s.catNum}</div>
                            <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color: s.images.length > 0 ? "#64b67a" : "rgba(255,255,255,0.2)" }}>
                              {s.images.length > 0 ? `✓ ${countUnique(s.images)}` : "—"}
                            </div>
                            <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color: s.pdfs.length > 0 ? "#8275ab" : "rgba(255,255,255,0.2)" }}>
                              {s.pdfs.length > 0 ? `✓ ${countUnique(s.pdfs)}` : "—"}
                            </div>
                            {(() => {
                              const normKey = normalizeCatNum(s.catNum);
                              const gbifKey = gbifIndex.get(normKey);
                              if (gbifIndex.size === 0) {
                                // No GBIF data loaded — fall back to collection-level flag
                                return (
                                  <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color: col.gbifPublished ? "#8275ab" : "rgba(255,255,255,0.2)" }}>
                                    {col.gbifPublished ? "🌐" : "—"}
                                  </div>
                                );
                              }
                              return gbifKey ? (
                                <a href={`https://www.gbif.org/occurrence/${gbifKey}`} target="_blank" rel="noopener noreferrer"
                                  onClick={e => e.stopPropagation()}
                                  style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color:"#4aade8", textDecoration:"none", display:"flex", alignItems:"center", gap:3 }}
                                  title="Found on GBIF — click to view occurrence">
                                  ✓ GBIF
                                </a>
                              ) : (
                                <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color:"rgba(255,255,255,0.18)" }}
                                  title="Not found in loaded GBIF data">—</div>
                              );
                            })()}
                            {(() => {
                              const am = scoreAssetMetadata(s);
                              if (!am) return <div style={{ color:"rgba(255,255,255,0.18)", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>—</div>;
                              const msm = METADATA_STATUS_META[am.status];
                              return (
                                <div title={`Asset metadata: ${am.filled}/${am.total} fields filled (${am.pct}%)`}
                                  style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color: msm.color }}>
                                  {msm.icon} {am.pct}%
                                </div>
                              );
                            })()}
                            <div style={{ fontSize:10, color:"rgba(255,255,255,0.3)", fontFamily:"'Roboto Mono',monospace" }}>
                              {isOpen ? "▲ hide" : `▼ ${s.rows.length} file${s.rows.length !== 1 ? "s" : ""}`}
                            </div>
                          </div>

                          {/* Expanded — asset metadata breakdown + file list */}
                          {isOpen && (
                            <div style={{ margin:"0 16px 8px", background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:8, overflow:"hidden", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                              {/* Asset metadata field breakdown */}
                              {(() => {
                                const CORE_LABELS = {
                                  identifier:   "Identifier (URL)",
                                  type:         "Type",
                                  format:       "Format (MIME)",
                                  creator:      "Creator",
                                  licence:      "Licence",
                                  rightsHolder: "Rights Holder",
                                };
                                const EXT_LABELS = {
                                  description:         "Description",
                                  created:             "Date Created",
                                  publisher:           "Publisher",
                                  references:          "References",
                                  persistentIdentifier:"Persistent ID",
                                };
                                const getVal = f => {
                                  const row = s.rows.find(r => r[f] && r[f].trim());
                                  return row ? row[f].trim() : "";
                                };
                                const renderField = (key, label) => {
                                  const val = getVal(key);
                                  return (
                                    <div key={key} style={{ display:"flex", alignItems:"flex-start", gap:6, padding:"3px 0", borderBottom:"1px solid rgba(255,255,255,0.03)" }}>
                                      <span style={{ color: val ? "#64b67a" : "rgba(255,255,255,0.18)", fontSize:10, flexShrink:0, marginTop:1 }}>{val ? "✓" : "✗"}</span>
                                      <div style={{ flex:1, minWidth:0 }}>
                                        <span style={{ fontSize:9, color:"rgba(255,255,255,0.28)", textTransform:"uppercase", letterSpacing:"0.06em" }}>{label}</span>
                                        {val && <div style={{ fontSize:10, color:"rgba(255,255,255,0.5)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", marginTop:1 }} title={val}>{val}</div>}
                                      </div>
                                    </div>
                                  );
                                };
                                return (
                                  <div style={{ padding:"10px 14px", borderBottom:"1px solid rgba(255,255,255,0.07)", background:"rgba(0,0,0,0.15)" }}>
                                    <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Asset Metadata</div>
                                    <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:"0 24px" }}>
                                      <div>
                                        <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Core</div>
                                        {Object.entries(CORE_LABELS).map(([k, l]) => renderField(k, l))}
                                      </div>
                                      <div>
                                        <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Extended</div>
                                        {Object.entries(EXT_LABELS).map(([k, l]) => renderField(k, l))}
                                      </div>
                                    </div>
                                  </div>
                                );
                              })()}
                              {/* Storage coverage — full-width grid */}
                              <div style={{ padding:"10px 14px" }}>
                                <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Storage Coverage</div>
                                <div style={{ display:"grid", gridTemplateColumns:"repeat(6, 1fr)", gap:8 }}>
                                  {STORAGE_CATEGORIES.map(cat => {
                                    const catRows = s.rows.filter(r => r.scanType === cat.key);
                                    const has = catRows.length > 0;
                                    const latestDate = has
                                      ? catRows.map(r => r.created).filter(Boolean).sort().reverse()[0]
                                      : null;
                                    return (
                                      <div key={cat.key} style={{
                                        background: has ? "rgba(255,255,255,0.03)" : "rgba(0,0,0,0.2)",
                                        border: `1px solid ${has ? cat.color + "55" : "rgba(255,255,255,0.06)"}`,
                                        borderRadius:6,
                                        padding:"8px 10px",
                                      }}>
                                        <div style={{ fontSize:9, fontWeight:700, textTransform:"uppercase", letterSpacing:"0.06em", color: has ? cat.color : "rgba(255,255,255,0.18)", marginBottom:5 }}>
                                          {cat.label}
                                        </div>
                                        <div style={{ marginBottom:4 }}>
                                          {has
                                            ? <span style={{ color:"#64b67a", fontSize:13 }}>✓</span>
                                            : <span style={{ color:"#e57373", fontSize:10 }}>✗ missing</span>
                                          }
                                        </div>
                                        <div style={{ fontSize:9, color:"rgba(255,255,255,0.22)", marginBottom: has ? 6 : 0 }}>
                                          {latestDate ?? (has ? "—" : "")}
                                        </div>
                                        {has && catRows.map((r, j) => {
                                          const kind = classifyAsset(r.title, r.type, r.format);
                                          const kCol = kind==="image"?"#64b67a":kind==="pdf"?"#8275ab":kind==="csv"?"#8275ab":"#94a3b8";
                                          return (
                                            <div key={j} style={{ display:"flex", gap:4, alignItems:"center", marginTop:3 }}>
                                              <span style={{ color:kCol, fontSize:10, flexShrink:0 }}>{kind==="image"?"🖼️":kind==="pdf"?"📄":kind==="csv"?"📋":"📎"}</span>
                                              <span style={{ color:"rgba(255,255,255,0.5)", fontSize:9, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={r.title}>{r.title}</span>
                                            </div>
                                          );
                                        })}
                                      </div>
                                    );
                                  })}
                                </div>
                              </div>
                            </div>
                          )}
                        </div>
                      );
                    })}

                    {/* Archival Documents section */}
                    {archivalCount > 0 && (() => {
                      const grouped = {};
                      col.archivalDocs.forEach(d => { const k = d.title || "Untitled"; if (!grouped[k]) grouped[k] = []; grouped[k].push(d); });
                      return (
                        <div style={{ borderTop:"2px solid rgba(130,117,171,0.3)" }}>
                          <div style={{ padding:"10px 22px 6px", fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(130,117,171,0.8)", textTransform:"uppercase", letterSpacing:"0.08em", background:"rgba(130,117,171,0.05)" }}>▤ Archival Documents</div>
                          {Object.entries(grouped).map(([title, docs], gi) => {
                            const rowKey = `${col.id}:archival:${title}`;
                            const isOpen = expandedSet === rowKey;
                            const locationCount = STORAGE_CATEGORIES.filter(cat => docs.some(d => d.scanType === cat.key)).length;
                            const totalFiles = docs.length;
                            return (
                              <div key={title}>
                                <div onClick={() => setExpandedSet(isOpen ? null : rowKey)}
                                  style={{ display:"flex", alignItems:"center", gap:12, padding:"10px 22px", borderBottom: !isOpen && gi < Object.keys(grouped).length - 1 ? "1px solid rgba(255,255,255,0.04)" : "none", cursor:"pointer", background: isOpen ? "rgba(255,255,255,0.03)" : "transparent" }}
                                  onMouseEnter={e => { if (!isOpen) e.currentTarget.style.background = "rgba(255,255,255,0.02)"; }}
                                  onMouseLeave={e => { if (!isOpen) e.currentTarget.style.background = "transparent"; }}>
                                  <span style={{ color:"#8275ab", fontSize:13, flexShrink:0 }}>▤</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color:"#8275ab", fontWeight:600, flex:1, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={title}>{title}</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:10, color:"rgba(255,255,255,0.3)", flexShrink:0 }}>{locationCount} / {STORAGE_CATEGORIES.length} locations</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:10, color:"rgba(255,255,255,0.3)", flexShrink:0 }}>{isOpen ? "▲ hide" : `▼ ${totalFiles} file${totalFiles !== 1 ? "s" : ""}`}</span>
                                </div>
                                {isOpen && (
                                  <div style={{ margin:"0 16px 8px", background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:8, overflow:"hidden", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                                    {/* Asset metadata for this archival document */}
                                    {(() => {
                                      const ref = docs[0];
                                      const CORE = { identifier:"Identifier (URL)", type:"Type", format:"Format (MIME)", creator:"Creator", licence:"Licence", rightsHolder:"Rights Holder" };
                                      const EXT  = { description:"Description", created:"Date Created", publisher:"Publisher", references:"References", persistentIdentifier:"Persistent ID" };
                                      const getVal = f => { const r = docs.find(d => d[f] && d[f].toString().trim()); return r ? r[f].toString().trim() : ""; };
                                      const renderF = (key, label) => {
                                        const val = getVal(key);
                                        return (
                                          <div key={key} style={{ display:"flex", alignItems:"flex-start", gap:6, padding:"3px 0", borderBottom:"1px solid rgba(255,255,255,0.03)" }}>
                                            <span style={{ color: val ? "#64b67a" : "rgba(255,255,255,0.18)", fontSize:10, flexShrink:0, marginTop:1 }}>{val ? "✓" : "✗"}</span>
                                            <div style={{ flex:1, minWidth:0 }}>
                                              <span style={{ fontSize:9, color:"rgba(255,255,255,0.28)", textTransform:"uppercase", letterSpacing:"0.06em" }}>{label}</span>
                                              {val && <div style={{ fontSize:10, color:"rgba(255,255,255,0.5)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", marginTop:1 }} title={val}>{val}</div>}
                                            </div>
                                          </div>
                                        );
                                      };
                                      return (
                                        <div style={{ padding:"10px 14px", borderBottom:"1px solid rgba(255,255,255,0.07)", background:"rgba(0,0,0,0.15)" }}>
                                          <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Asset Metadata</div>
                                          <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:"0 24px" }}>
                                            <div>
                                              <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Core</div>
                                              {Object.entries(CORE).map(([k, l]) => renderF(k, l))}
                                            </div>
                                            <div>
                                              <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Extended</div>
                                              {Object.entries(EXT).map(([k, l]) => renderF(k, l))}
                                            </div>
                                          </div>
                                        </div>
                                      );
                                    })()}
                                    {/* Storage coverage */}
                                    <div style={{ padding:"12px 14px" }}>
                                      <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Storage Coverage</div>
                                      <div style={{ display:"grid", gridTemplateColumns:"repeat(6, 1fr)", gap:8 }}>
                                        {STORAGE_CATEGORIES.map(cat => {
                                          const catRows = docs.filter(d => d.scanType === cat.key);
                                          const has = catRows.length > 0;
                                          const latestDate = has ? catRows.map(d => d.created).filter(Boolean).sort().reverse()[0] : null;
                                          return (
                                            <div key={cat.key} style={{ background: has ? "rgba(255,255,255,0.03)" : "rgba(0,0,0,0.2)", border:`1px solid ${has ? cat.color+"55" : "rgba(255,255,255,0.06)"}`, borderRadius:6, padding:"8px 10px" }}>
                                              <div style={{ fontSize:9, fontWeight:700, textTransform:"uppercase", letterSpacing:"0.06em", color: has ? cat.color : "rgba(255,255,255,0.18)", marginBottom:5 }}>{cat.label}</div>
                                              <div style={{ marginBottom:4 }}>{has ? <span style={{ color:"#64b67a", fontSize:13 }}>✓</span> : <span style={{ color:"#e57373", fontSize:10 }}>✗ missing</span>}</div>
                                              <div style={{ fontSize:9, color:"rgba(255,255,255,0.22)", marginBottom: has ? 6 : 0 }}>{latestDate ?? (has ? "—" : "")}</div>
                                              {has && catRows.map((d, j) => (
                                                <div key={j} style={{ display:"flex", gap:4, alignItems:"center", marginTop:3 }}>
                                                  <span style={{ color:"#8275ab", fontSize:10, flexShrink:0 }}>📄</span>
                                                  <span style={{ color:"rgba(255,255,255,0.5)", fontSize:9, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={d.title}>{d.title}</span>
                                                </div>
                                              ))}
                                            </div>
                                          );
                                        })}
                                      </div>
                                    </div>
                                  </div>
                                )}
                              </div>
                            );
                          })}
                        </div>
                      );
                    })()}

                    {/* Metadata section */}
                    {col.csvs.length > 0 && (() => {
                      const grouped = {};
                      col.csvs.forEach(r => { const k = r.title || "Untitled"; if (!grouped[k]) grouped[k] = []; grouped[k].push(r); });
                      return (
                        <div style={{ borderTop:"2px solid rgba(100,182,122,0.3)" }}>
                          <div style={{ padding:"10px 22px 6px", fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(100,182,122,0.8)", textTransform:"uppercase", letterSpacing:"0.08em", background:"rgba(100,182,122,0.05)" }}>📋 Metadata</div>
                          {Object.entries(grouped).map(([title, rows], gi) => {
                            const rowKey = `${col.id}:csv:${title}`;
                            const isOpen = expandedSet === rowKey;
                            const locationCount = STORAGE_CATEGORIES.filter(cat => rows.some(r => r.scanType === cat.key)).length;
                            const totalFiles = rows.length;
                            return (
                              <div key={title}>
                                <div onClick={() => setExpandedSet(isOpen ? null : rowKey)}
                                  style={{ display:"flex", alignItems:"center", gap:12, padding:"10px 22px", borderBottom: !isOpen && gi < Object.keys(grouped).length - 1 ? "1px solid rgba(255,255,255,0.04)" : "none", cursor:"pointer", background: isOpen ? "rgba(255,255,255,0.03)" : "transparent" }}
                                  onMouseEnter={e => { if (!isOpen) e.currentTarget.style.background = "rgba(255,255,255,0.02)"; }}
                                  onMouseLeave={e => { if (!isOpen) e.currentTarget.style.background = "transparent"; }}>
                                  <span style={{ color:"#64b67a", fontSize:13, flexShrink:0 }}>📋</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:11, color:"#64b67a", fontWeight:600, flex:1, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={title}>{title}</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:10, color:"rgba(255,255,255,0.3)", flexShrink:0 }}>{locationCount} / {STORAGE_CATEGORIES.length} locations</span>
                                  <span style={{ fontFamily:"'Roboto Mono',monospace", fontSize:10, color:"rgba(255,255,255,0.3)", flexShrink:0 }}>{isOpen ? "▲ hide" : `▼ ${totalFiles} file${totalFiles !== 1 ? "s" : ""}`}</span>
                                </div>
                                {isOpen && (
                                  <div style={{ margin:"0 16px 8px", background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:8, overflow:"hidden", fontSize:11, fontFamily:"'Roboto Mono',monospace" }}>
                                    {/* Asset metadata for this metadata file */}
                                    {(() => {
                                      const CORE = { identifier:"Identifier (URL)", type:"Type", format:"Format (MIME)", creator:"Creator", licence:"Licence", rightsHolder:"Rights Holder" };
                                      const EXT  = { description:"Description", created:"Date Created", publisher:"Publisher", references:"References", persistentIdentifier:"Persistent ID" };
                                      const getVal = f => { const r = rows.find(d => d[f] && d[f].toString().trim()); return r ? r[f].toString().trim() : ""; };
                                      const renderF = (key, label) => {
                                        const val = getVal(key);
                                        return (
                                          <div key={key} style={{ display:"flex", alignItems:"flex-start", gap:6, padding:"3px 0", borderBottom:"1px solid rgba(255,255,255,0.03)" }}>
                                            <span style={{ color: val ? "#64b67a" : "rgba(255,255,255,0.18)", fontSize:10, flexShrink:0, marginTop:1 }}>{val ? "✓" : "✗"}</span>
                                            <div style={{ flex:1, minWidth:0 }}>
                                              <span style={{ fontSize:9, color:"rgba(255,255,255,0.28)", textTransform:"uppercase", letterSpacing:"0.06em" }}>{label}</span>
                                              {val && <div style={{ fontSize:10, color:"rgba(255,255,255,0.5)", overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", marginTop:1 }} title={val}>{val}</div>}
                                            </div>
                                          </div>
                                        );
                                      };
                                      return (
                                        <div style={{ padding:"10px 14px", borderBottom:"1px solid rgba(255,255,255,0.07)", background:"rgba(0,0,0,0.15)" }}>
                                          <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Asset Metadata</div>
                                          <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:"0 24px" }}>
                                            <div>
                                              <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Core</div>
                                              {Object.entries(CORE).map(([k, l]) => renderF(k, l))}
                                            </div>
                                            <div>
                                              <div style={{ fontSize:9, color:"rgba(255,255,255,0.2)", textTransform:"uppercase", letterSpacing:"0.07em", marginBottom:4 }}>Extended</div>
                                              {Object.entries(EXT).map(([k, l]) => renderF(k, l))}
                                            </div>
                                          </div>
                                        </div>
                                      );
                                    })()}
                                    {/* Storage coverage */}
                                    <div style={{ padding:"12px 14px" }}>
                                      <div style={{ fontSize:9, color:"rgba(255,255,255,0.3)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>Storage Coverage</div>
                                      <div style={{ display:"grid", gridTemplateColumns:"repeat(6, 1fr)", gap:8 }}>
                                      {STORAGE_CATEGORIES.map(cat => {
                                        const catRows = rows.filter(r => r.scanType === cat.key);
                                        const has = catRows.length > 0;
                                        const latestDate = has ? catRows.map(r => r.created).filter(Boolean).sort().reverse()[0] : null;
                                        return (
                                          <div key={cat.key} style={{ background: has ? "rgba(255,255,255,0.03)" : "rgba(0,0,0,0.2)", border:`1px solid ${has ? cat.color+"55" : "rgba(255,255,255,0.06)"}`, borderRadius:6, padding:"8px 10px" }}>
                                            <div style={{ fontSize:9, fontWeight:700, textTransform:"uppercase", letterSpacing:"0.06em", color: has ? cat.color : "rgba(255,255,255,0.18)", marginBottom:5 }}>{cat.label}</div>
                                            <div style={{ marginBottom:4 }}>{has ? <span style={{ color:"#64b67a", fontSize:13 }}>✓</span> : <span style={{ color:"#e57373", fontSize:10 }}>✗ missing</span>}</div>
                                            <div style={{ fontSize:9, color:"rgba(255,255,255,0.22)", marginBottom: has ? 6 : 0 }}>{latestDate ?? (has ? "—" : "")}</div>
                                            {has && catRows.map((r, j) => (
                                              <div key={j} style={{ display:"flex", gap:4, alignItems:"center", marginTop:3 }}>
                                                <span style={{ color:"#64b67a", fontSize:10, flexShrink:0 }}>📋</span>
                                                <span style={{ color:"rgba(255,255,255,0.5)", fontSize:9, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap" }} title={r.title}>{r.title}</span>
                                              </div>
                                            ))}
                                          </div>
                                        );
                                      })}
                                      </div>
                                    </div>
                                  </div>
                                )}
                              </div>
                            );
                          })}
                        </div>
                      );
                    })()}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

// ─── Heatmap Tab ─────────────────────────────────────────────────────────────
function HeatmapTab({ records, scanDone }) {
  const mapDiv  = useRef(null);
  const mapRef  = useRef(null);
  const heatRef = useRef(null);
  const [ready,     setReady    ] = useState(false);
  const [mapFailed, setMapFailed] = useState(false);
  const [colorBy,   setColorBy  ] = useState("all");
  const [radius,    setRadius   ] = useState(18);

  const withCoords = useMemo(() => records.filter(r => r.lat && r.lng), [records]);

  // Load Leaflet, then Leaflet.heat
  useLeaflet(() => {
    if (window.L.heatLayer) { setReady(true); return; }
    if (document.getElementById("leaflet-heat-js")) {
      // already injected, wait for it
      let checks = 0;
      const iv = setInterval(() => {
        checks++;
        if (window.L.heatLayer) { clearInterval(iv); setReady(true); }
        else if (checks > 100) clearInterval(iv);
      }, 50);
      return;
    }
    const s = document.createElement("script");
    s.id = "leaflet-heat-js";
    s.src = "https://unpkg.com/leaflet.heat@0.2.0/dist/leaflet-heat.js";
    s.onload = () => setReady(true);
    s.onerror = () => setMapFailed(true);
    document.head.appendChild(s);
  }, () => setMapFailed(true));

  // Init map once Leaflet + heat plugin are ready
  useEffect(() => {
    if (!ready || !mapDiv.current || mapRef.current) return;
    const L = window.L;
    const map = L.map(mapDiv.current, { center: [-25, 27], zoom: 4, zoomControl: true, scrollWheelZoom: true });
    L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_nolabels/{z}/{x}/{y}{r}.png", {
      attribution: "© OpenStreetMap © CARTO", subdomains: "abcd", maxZoom: 19,
    }).addTo(map);
    L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_only_labels/{z}/{x}/{y}{r}.png", {
      subdomains: "abcd", maxZoom: 19, pane: "shadowPane",
    }).addTo(map);
    mapRef.current = map;
  }, [ready]);

  // Rebuild heat layer whenever records, colorBy, or radius changes
  useEffect(() => {
    if (!ready || !mapRef.current || !window.L?.heatLayer) return;
    if (heatRef.current) { mapRef.current.removeLayer(heatRef.current); heatRef.current = null; }

    let subset = withCoords;
    if (colorBy === "digitized")    subset = withCoords.filter(r => r.hasImage);
    if (colorBy === "undigitized")  subset = withCoords.filter(r => !r.hasImage);
    if (colorBy === "types")        subset = withCoords.filter(r => r.typeStatus);

    const pts = subset.map(r => [r.lat, r.lng, 1]);
    if (!pts.length) return;

    heatRef.current = window.L.heatLayer(pts, {
      radius,
      blur: Math.round(radius * 0.8),
      maxZoom: 10,
      gradient: { 0.2: "#1a3a2a", 0.4: "#2d6a4f", 0.6: "#52b788", 0.8: "#95d5b2", 1.0: "#f9fbfa" },
    }).addTo(mapRef.current);
  }, [ready, withCoords, colorBy, radius]);

  const FILTERS = [
    { id:"all",         label:"All records"    },
    { id:"digitized",   label:"Imaged only"    },
    { id:"undigitized", label:"Not yet imaged" },
    { id:"types",       label:"Type specimens" },
  ];

  if (!scanDone) return (
    <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14 }}>
      <div style={{ fontSize:40, marginBottom:12 }}>🌡️</div>
      Load a CSV or run a GBIF scan to see the collection heatmap.
    </div>
  );

  return (
    <div style={{ animation:"fadeUp 0.3s ease" }}>
      {/* Stats row */}
      <div style={{ display:"flex", gap:16, marginBottom:20, flexWrap:"wrap" }}>
        {[
          { label:"Records with coordinates", value:fmt(withCoords.length), color:"#64b67a" },
          { label:"Without coordinates",      value:fmt(records.length - withCoords.length), color:"#e05a2b" },
          { label:"Coverage",                 value:`${pct(withCoords.length, records.length)}%`, color:"#8275ab" },
        ].map(s => (
          <div key={s.label} style={{ background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:10, padding:"14px 20px", flex:1, minWidth:160 }}>
            <div style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:6 }}>{s.label}</div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontSize:24, fontWeight:700, color:s.color }}>{s.value}</div>
          </div>
        ))}
      </div>

      {/* Controls */}
      <div style={{ display:"flex", alignItems:"center", gap:14, marginBottom:14, flexWrap:"wrap" }}>
        <span style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textTransform:"uppercase", letterSpacing:"0.08em" }}>Show:</span>
        {FILTERS.map(f => (
          <button key={f.id} onClick={() => setColorBy(f.id)}
            style={{ background: colorBy===f.id ? "rgba(100,182,122,0.18)" : "rgba(255,255,255,0.04)", border:`1px solid ${colorBy===f.id ? "#64b67a66" : "rgba(255,255,255,0.1)"}`, color: colorBy===f.id ? "#64b67a" : "rgba(255,255,255,0.45)", borderRadius:7, padding:"6px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
            {f.label}
          </button>
        ))}
        <div style={{ display:"flex", alignItems:"center", gap:8, marginLeft:"auto" }}>
          <span style={{ fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)" }}>Radius: {radius}px</span>
          <input type="range" min={8} max={40} value={radius} onChange={e => setRadius(+e.target.value)}
            style={{ accentColor:"#64b67a", cursor:"pointer", width:100 }} />
        </div>
      </div>

      {/* Map */}
      {mapFailed ? (
        <div style={{ background:"rgba(224,90,43,0.08)", border:"1px solid rgba(224,90,43,0.2)", borderRadius:12, padding:"32px", textAlign:"center", color:"rgba(255,255,255,0.5)", fontSize:14 }}>
          The Leaflet map library could not be loaded. Check your network connection.
        </div>
      ) : (
        <div style={{ position:"relative", borderRadius:14, overflow:"hidden", border:"1px solid rgba(255,255,255,0.07)" }}>
          <div ref={mapDiv} style={{ height:520, background:"#0d1a12" }} />
          {!ready && (
            <div style={{ position:"absolute", inset:0, display:"flex", alignItems:"center", justifyContent:"center", background:"rgba(15,26,20,0.7)", fontSize:13, color:"rgba(255,255,255,0.4)" }}>
              Loading map…
            </div>
          )}
        </div>
      )}
    </div>
  );
}

// ─── Main App ─────────────────────────────────────────────────────────────────

function App() {
  const [tab,           setTab          ] = useState(() => localStorage.getItem("activeTab") || "overview");
  const [mapVisitCount, setMapVisitCount] = useState(0);
  const [scanning,      setScanning     ] = useState(false);
  const [scanDone,      setScanDone     ] = useState(false);
  const [records,       setRecords      ] = useState([]);
  const [totalFetched,  setTotalFetched ] = useState(0);
  const [countryStatus, setCountryStatus] = useState({});
  const [fBasis,        setFBasis       ] = useState("all");
  const [search,        setSearch       ] = useState("");
  const [fStatus,       setFStatus      ] = useState("all");
  const [fInst,         setFInst        ] = useState("all");
  const [selected,      setSelected     ] = useState(null);
  const [animIn,        setAnimIn       ] = useState(false);
  const [csvFilename,   setCsvFilename  ] = useState(null);
  const [restoredFromCache, setRestoredFromCache] = useState(false);
  const [cacheRestoring,    setCacheRestoring   ] = useState(false);
  const [restoreProgress,   setRestoreProgress  ] = useState({ loaded: 0, total: 0, chunk: 0, chunks: 0 });
  const [csvLoading,    setCsvLoading   ] = useState(false);
  const [csvCounting,   setCsvCounting  ] = useState(false);
  const [csvProgress,   setCsvProgress  ] = useState(0);
  const [csvTotal,      setCsvTotal     ] = useState(0);

  const isRunning  = useRef(false);
  const fileInputRef = useRef(null);
  const workerRef  = useRef(null);
  const recordsRef = useRef([]);
  const renderTimerRef = useRef(null);

  useEffect(() => { setTimeout(() => setAnimIn(true), 80); }, []);

  // ── Restore from IndexedDB on mount ──
  useEffect(() => {
    setCacheRestoring(true);
    idbLoad(
      (records, meta) => {
        setCacheRestoring(false);
        if (records && records.length > 0) {
          // If old cache lacks province field, backfill it (deferred so first render isn't blocked)
          const needsBackfill = records.length > 0 && records[0].province === undefined;
          if (needsBackfill) {
            // Show data immediately, backfill province in background
            recordsRef.current = records;
            setRecords(records);
            setTotalFetched(meta.total || records.length);
            setScanDone(true);
            if (meta.filename) setCsvFilename(meta.filename);
            setRestoredFromCache(true);
            // Backfill province off the critical path
            setTimeout(() => {
              const backfilled = records.map(r => ({ ...r, province: normaliseProvince(r.localityRaw || r.locality) }));
              recordsRef.current = backfilled;
              setRecords(backfilled);
              idbSave(backfilled, { total: backfilled.length, filename: meta.filename });
            }, 500);
          } else {
            recordsRef.current = records;
            setRecords(records);
            setTotalFetched(meta.total || records.length);
            setScanDone(true);
            if (meta.filename) setCsvFilename(meta.filename);
            setRestoredFromCache(true);
          }
        }
      },
      (loaded, total, chunk, chunks) => {
        setRestoreProgress({ loaded, total, chunk, chunks });
      }
    );
  }, []);

  // ── Shared worker boot — accepts either a File or a fetch Response ──
  const startWorker = (fileOrUrl) => {
    if (workerRef.current) workerRef.current.terminate();
    if (renderTimerRef.current) clearInterval(renderTimerRef.current);
    recordsRef.current = [];
    idbClear();
    setRestoredFromCache(false);
    setCsvLoading(true);
    setCsvCounting(false);
    setCsvProgress(0);
    setCsvTotal(0);
    setRecords([]);
    setTotalFetched(0);
    setScanDone(false);
    setScanning(false);
    setCountryStatus({});

    const worker = new Worker("/csvWorker.js");
    workerRef.current = worker;

    // Flush ref snapshot to React state every 300ms so dashboard updates live
    renderTimerRef.current = setInterval(() => {
      if (recordsRef.current.length > 0) {
        setRecords(recordsRef.current.slice());
      }
    }, 300);

    worker.onmessage = (ev) => {
      const { type, batch, loaded, total, error } = ev.data;
      if (type === "counting") {
        setCsvCounting(true);
      }
      if (type === "total") {
        setCsvCounting(false);
        setCsvTotal(ev.data.total);
      }
      if (type === "batch") {
        // Push into ref — no spread of existing array, O(1) per batch
        for (let i = 0; i < batch.length; i++) recordsRef.current.push(batch[i]);
        setTotalFetched(loaded);
        setCsvProgress(loaded);
      }
      if (type === "done") {
        if (batch && batch.length) {
          for (let i = 0; i < batch.length; i++) recordsRef.current.push(batch[i]);
        }
        clearInterval(renderTimerRef.current);
        renderTimerRef.current = null;
        const finalRecords = recordsRef.current.slice();
        // Final snapshot — set once with complete data
        setRecords(finalRecords);
        setTotalFetched(loaded);
        setCsvProgress(loaded);
        setCsvTotal(loaded);
        setCsvLoading(false);
        // Persist to IndexedDB so refresh doesn't lose data
        idbSave(finalRecords, { filename: workerRef._filename || null, total: loaded, source: "csv" });
        setTimeout(() => setScanDone(true), 150);
        worker.terminate();
        workerRef.current = null;
      }
      if (type === "error") {
        clearInterval(renderTimerRef.current);
        renderTimerRef.current = null;
        setCsvLoading(false);
        worker.terminate();
        workerRef.current = null;
      }
    };

    worker.postMessage(fileOrUrl);
  };

  // ── Manual CSV upload ──
  const handleCSVLoad = (e) => {
    const file = e.target.files[0];
    if (!file) return;
    setCsvFilename(file.name);
    workerRef._filename = file.name;
    startWorker({ file });
  };

  // ── GBIF scan callbacks ──
  const onCountryStart    = useCallback((code) => setCountryStatus(p => ({ ...p, [code]:{ status:"loading", fetched:0, total:0 } })), []);
  const onCountryProgress = useCallback((code, fetched, total) => setCountryStatus(p => ({ ...p, [code]:{ status:"loading", fetched, total } })), []);
  const onCountryDone     = useCallback((code, status, total) => setCountryStatus(p => ({ ...p, [code]:{ status, fetched:total, total } })), []);
  const onBatch           = useCallback((snap, count) => { setRecords(snap); setTotalFetched(count); }, []);
  const onComplete = useCallback((count) => {
    setTotalFetched(count);
    setScanning(false);
    setScanDone(count > 0);
    isRunning.current = false;
    // Persist GBIF scan results to IndexedDB
    idbSave(recordsRef.current.slice(), { filename: null, total: count, source: "gbif" });
  }, []);

  const handleStart = () => {
    if (isRunning.current) return;
    isRunning.current = true;
    setRecords([]); setTotalFetched(0); setScanDone(false); setScanning(true);
    idbClear();
    const init = {};
    SADC_COUNTRIES.forEach(({ code }) => { init[code] = { status:"queued", fetched:0, total:0 }; });
    setCountryStatus(init);
    runScan(onCountryStart, onCountryProgress, onCountryDone, onBatch, onComplete);
  };

  const handleStop = () => {
    stopScan(); setScanning(false); isRunning.current = false;
    if ((records||[]).length > 0) setScanDone(true);
  };

  // ── Derived metrics — all memoized so tab switches never re-run these loops ──
  const safeRecords = useMemo(() => records || [], [records]);

  const { total, withImg, digitized, needReview, typeSpecimenCount, typesWithoutImg, noCoords } = useMemo(() => ({
    total:            safeRecords.length,
    withImg:          safeRecords.filter(r=>r.hasImage).length,
    digitized:        safeRecords.filter(r=>r.status==="digitized").length,
    needReview:       safeRecords.filter(r=>r.status==="needs_review").length,
    typeSpecimenCount:safeRecords.filter(r=>r.typeStatus).length,
    typesWithoutImg:  safeRecords.filter(r=>r.typeStatus&&!r.hasImage).length,
    noCoords:         safeRecords.filter(r=>!r.hasCoords).length,
  }), [safeRecords]);

  const SPECIMEN_TYPES = useMemo(() => new Set(["PRESERVED_SPECIMEN","FOSSIL_SPECIMEN","LIVING_SPECIMEN","MATERIAL_SAMPLE","MATERIAL_CITATION"]), []);

  const filteredRecords = useMemo(() =>
    fBasis === "all" ? safeRecords :
    fBasis === "SPECIMENS" ? safeRecords.filter(r => SPECIMEN_TYPES.has(r.basisOfRecord)) :
    safeRecords.filter(r => r.basisOfRecord === fBasis),
  [safeRecords, fBasis, SPECIMEN_TYPES]);

  const { kingdomList, basisList, instList, countryList } = useMemo(() => {
    const kingdomMap={}, basisMap={}, instMap={}, countryMap={};
    filteredRecords.forEach(r => {
      const k=r.kingdom||"Other"; if(!kingdomMap[k])kingdomMap[k]={name:k,total:0,withImage:0}; kingdomMap[k].total++; if(r.hasImage)kingdomMap[k].withImage++;
      const ik=r.institution||"OTHER"; if(!instMap[ik])instMap[ik]={code:ik,total:0,withImage:0,color:PALETTE[Object.keys(instMap).length%PALETTE.length]}; instMap[ik].total++; if(r.hasImage)instMap[ik].withImage++;
      const ck=r.country||"Unknown"; if(!countryMap[ck])countryMap[ck]={name:ck,total:0,withImage:0}; countryMap[ck].total++; if(r.hasImage)countryMap[ck].withImage++;
      const bak=r.basisOfRecord||"UNKNOWN"; if(!basisMap[bak])basisMap[bak]={name:bak,total:0,withImage:0}; basisMap[bak].total++; if(r.hasImage)basisMap[bak].withImage++;
    });
    return {
      kingdomList: Object.values(kingdomMap).sort((a,b)=>b.total-a.total),
      basisList:   Object.values(basisMap).sort((a,b)=>b.total-a.total),
      instList:    Object.values(instMap).sort((a,b)=>b.total-a.total),
      countryList: Object.values(countryMap).sort((a,b)=>b.total-a.total),
    };
  }, [filteredRecords]);

  const filtered = useMemo(() => filteredRecords.filter(r => {
    const ms = !search || r.catNum.toLowerCase().includes(search.toLowerCase()) || r.taxon.toLowerCase().includes(search.toLowerCase());
    return ms && (fStatus==="all"||r.status===fStatus) && (fInst==="all"||r.institution===fInst);
  }), [filteredRecords, search, fStatus, fInst]);

  const totalKnown = Object.values(countryStatus).reduce((s,c) => s+(c.total||0), 0);
  const TABS = [
    { id:"overview",     label:"Overview"        },
    { id:"catalogue",    label:"GBIF Catalogue"  },
    { id:"institutions", label:"Institutions"    },
    { id:"map",          label:"Collection History" },
    { id:"priority",     label:"🎯 Priority"     },
    { id:"heatmap",      label:"🌡️ Heatmap"      },
    { id:"digtracker",   label:"📷 Digitisation" },
  ];

  return (
    <div style={{ minHeight:"100vh", background:"#0f1a14", color:"#f9fbfa", fontFamily:"'Roboto',sans-serif", opacity:animIn?1:0, transform:animIn?"none":"translateY(10px)", transition:"opacity 0.5s,transform 0.5s" }}>
      {cacheRestoring && <CacheRestoreScreen loaded={restoreProgress.loaded} total={restoreProgress.total} chunk={restoreProgress.chunk} chunks={restoreProgress.chunks} />}
      <style>{`
        @import url('https://fonts.googleapis.com/css2?family=Roboto:wght@400;500;700;900&family=Roboto+Mono:wght@400;500&display=swap');
        *{box-sizing:border-box;margin:0;padding:0}
        ::-webkit-scrollbar{width:4px}::-webkit-scrollbar-thumb{background:rgba(255,255,255,0.15);border-radius:99px}
        input::placeholder{color:rgba(255,255,255,0.25)}
        input:focus,select:focus,button:focus{outline:none}
        @keyframes pulse{0%,100%{opacity:1}50%{opacity:0.4}}
        @keyframes spin{from{transform:rotate(0deg)}to{transform:rotate(360deg)}}
        @keyframes fadeUp{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:none}}
      `}</style>

      {/* ── Header ── */}
      <div style={{ borderBottom:"1px solid rgba(255,255,255,0.07)", padding:"0 32px", display:"flex", alignItems:"center", justifyContent:"space-between", height:64, position:"sticky", top:0, background:"rgba(15,26,20,0.95)", backdropFilter:"blur(12px)", zIndex:100 }}>
        <div style={{ display:"flex", alignItems:"center", gap:16 }}>
          <div style={{ width:36, height:36, background:"linear-gradient(135deg,#64b67a,#64b67a)", borderRadius:10, display:"flex", alignItems:"center", justifyContent:"center", fontSize:18 }}>🌿</div>
          <div>
            <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:800, fontSize:15, letterSpacing:"0.02em" }}>NSCF Digitisation Dashboard</div>
            <div style={{ fontSize:11, color:"rgba(255,255,255,0.35)", fontFamily:"'Roboto Mono',monospace", letterSpacing:"0.06em" }}>NATURAL SCIENCE COLLECTIONS FACILITY</div>
          </div>
        </div>
        <div style={{ display:"flex", alignItems:"center", gap:16 }}>
          <input ref={fileInputRef} type="file" accept=".csv,.txt,.tsv" onChange={handleCSVLoad} style={{ display:"none" }} />
          <button type="button" onClick={() => fileInputRef.current?.click()} style={{ background:"rgba(255,255,255,0.06)", border:"1px solid rgba(255,255,255,0.12)", color:"rgba(255,255,255,0.7)", borderRadius:8, padding:"7px 16px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace", display:"flex", alignItems:"center", gap:7 }}>
            📂 {csvFilename ? csvFilename.slice(0,24)+(csvFilename.length>24?"…":"") : "Load GBIF CSV"}
          </button>
          <div style={{ display:"flex", alignItems:"center", gap:8 }}>
            <div style={{ width:8, height:8, borderRadius:"50%", background:scanDone?"#64b67a":scanning?"#f19b41":"rgba(255,255,255,0.2)", animation:scanning?"pulse 1.5s infinite":"none" }} />
            <span style={{ fontSize:12, color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace" }}>
              {scanning ? `Scanning… ${fmt(totalFetched)} records` : scanDone ? `${fmt(totalFetched)} records loaded` : "Ready"}
            </span>
            {restoredFromCache && !scanning && (
              <span style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"#64b67a", background:"rgba(74,222,128,0.1)", border:"1px solid rgba(74,222,128,0.25)", borderRadius:4, padding:"2px 7px" }}>↺ restored</span>
            )}
          </div>
        </div>
      </div>

      <div style={{ maxWidth:1280, margin:"0 auto", padding:"28px 32px" }}>

        {/* ── GBIF scan progress ── */}
        {(scanning || (scanDone && totalKnown > 0)) && (
          <div style={{ marginBottom:24, background:"rgba(255,255,255,0.03)", border:"1px solid rgba(255,255,255,0.08)", borderRadius:12, padding:"16px 24px" }}>
            <div style={{ display:"flex", justifyContent:"space-between", marginBottom:10 }}>
              <span style={{ fontSize:13, fontWeight:500 }}>{scanning?"Scanning all 16 SADC countries…":"Scan complete"}</span>
              <span style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)" }}>{fmt(totalFetched)} / {fmt(totalKnown)} ({pct(totalFetched,totalKnown)}%)</span>
            </div>
            <Bar value={totalFetched} max={totalKnown||1} color="linear-gradient(90deg,#64b67a,#64b67a)" height={6} />
            <div style={{ marginTop:14, display:"flex", flexWrap:"wrap", gap:8 }}>
              {SADC_COUNTRIES.map(({ code, name }) => {
                const s = countryStatus[code] || { status:"queued", fetched:0, total:0 };
                return <CountryPill key={code} code={code} name={name} {...s} />;
              })}
            </div>
            {scanning && (
              <button type="button" onClick={handleStop} style={{ marginTop:14, background:"rgba(251,113,133,0.12)", border:"1px solid #e05a2b44", color:"#e05a2b", borderRadius:8, padding:"7px 20px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
                ■ Stop (keep loaded records)
              </button>
            )}
          </div>
        )}

        {/* ── CSV loading screen ── */}
        {csvLoading && <CSVLoadingScreen filename={csvFilename} loaded={csvProgress} total={csvTotal} records={safeRecords} counting={csvCounting} />}

        {/* ── Tabs ── */}
        <div style={{ display:"flex", gap:4, marginBottom:32, background:"rgba(255,255,255,0.04)", borderRadius:10, padding:4, width:"fit-content" }}>
          {TABS.map(t => (
            <button type="button" key={t.id} onClick={() => { setTab(t.id); localStorage.setItem("activeTab", t.id); if (t.id === "map") setMapVisitCount(n => n + 1); }} style={{ padding:"8px 20px", borderRadius:7, border:"none", cursor:"pointer", fontFamily:"'Roboto',sans-serif", fontSize:13, fontWeight:500, background:tab===t.id?"rgba(255,255,255,0.1)":"transparent", color:tab===t.id?"#f9fbfa":"rgba(255,255,255,0.4)", transition:"all 0.15s" }}>
              {t.label}
            </button>
          ))}
        </div>

        {/* ══ OVERVIEW ══ */}
        {tab === "overview" && (
          <div style={{ animation:"fadeUp 0.3s ease" }}>
            {!scanDone && !scanning && !csvLoading && (
              <div style={{ background:"rgba(96,165,250,0.06)", border:"1px solid rgba(96,165,250,0.2)", borderRadius:12, padding:"16px 24px", marginBottom:24, fontSize:13, color:"rgba(255,255,255,0.5)", display:"flex", alignItems:"center", gap:12 }}>
                <span style={{ fontSize:18 }}>💡</span>
                <span>Load a <strong style={{ color:"#8275ab", cursor:"pointer" }} onClick={()=>fileInputRef.current?.click()}>GBIF CSV</strong> or go to <strong style={{ color:"#8275ab", cursor:"pointer" }} onClick={()=>setTab("catalogue")}>GBIF Catalogue</strong> to run a live scan.</span>
              </div>
            )}
            <div style={{ background:"linear-gradient(135deg,rgba(74,222,128,0.08),rgba(34,211,238,0.05))", border:"1px solid rgba(74,222,128,0.15)", borderRadius:16, padding:"32px 40px", marginBottom:24, display:"flex", alignItems:"center", justifyContent:"space-between", flexWrap:"wrap", gap:24 }}>
              <div>
                <div style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", letterSpacing:"0.1em", textTransform:"uppercase", marginBottom:8 }}>
                  SADC Digitization Coverage · {total > 0 ? `${fmt(total)} records` : "No data yet"}
                </div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontSize:56, fontWeight:800, color:"#64b67a", lineHeight:1, letterSpacing:"-2px" }}>
                  {total > 0 ? pct(digitized,total) : "—"}{total > 0 && <span style={{ fontSize:28, opacity:0.6 }}>%</span>}
                </div>
                <div style={{ fontSize:14, color:"rgba(255,255,255,0.5)", marginTop:8 }}>
                  {total > 0 ? `${fmt(digitized)} of ${fmt(total)} records have images` : "Load a CSV or run a scan"}
                </div>
                {total > 0 && <div style={{ marginTop:16, width:320 }}><Bar value={digitized} max={total} color="linear-gradient(90deg,#64b67a,#64b67a)" height={10} /></div>}
              </div>
              <div style={{ display:"grid", gridTemplateColumns:"1fr 1fr", gap:16, minWidth:260 }}>
                {[
                  { val:total>0?fmt(total):"—",        label:"Records",      color:"#8275ab" },
                  { val:total>0?instList.length:"—",    label:"Institutions", color:"#f19b41" },
                  { val:total>0?countryList.length:"—", label:"Countries",    color:"#8275ab" },
                  { val:total>0?fmt(needReview):"—",    label:"Needs Review", color:"#e05a2b" },
                ].map(({ val, label, color }) => (
                  <div key={label} style={{ textAlign:"center" }}>
                    <div style={{ fontSize:26, fontWeight:700, fontFamily:"'Roboto',sans-serif", color }}>{val}</div>
                    <div style={{ fontSize:11, color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace", textTransform:"uppercase" }}>{label}</div>
                  </div>
                ))}
              </div>
            </div>
            <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:16, marginBottom:24 }}>
              <StatCard icon="🖼️" label="Image Coverage"     value={total>0?`${pct(withImg,total)}%`:"—"} sub={total>0?`${fmt(withImg)} of ${fmt(total)}`:"Scan to populate"} accent="#64b67a" />
              <StatCard icon="🏛️" label="Institutions Found" value={total>0?instList.length:"—"}           sub="across SADC"     accent="#8275ab" />
              <StatCard icon="🌍" label="Countries Covered"  value={total>0?countryList.length:"—"}         sub="in current scan" accent="#f19b41" />
              <StatCard icon="🔍" label="Needs Review"       value={total>0?fmt(needReview):"—"}            sub="flagged records" accent="#e05a2b" />
            </div>
            {total > 0 && basisList.length > 1 && (
              <div style={{ marginBottom:24, display:"flex", alignItems:"center", gap:12, flexWrap:"wrap" }}>
                <span style={{ fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textTransform:"uppercase", letterSpacing:"0.08em" }}>Filter by record type:</span>
                {[["all","All"], ["SPECIMENS","Specimens"], ...basisList.map(b=>[b.name,b.name.replace(/_/g," ")])].map(([val,label]) => (
                  <button type="button" key={val} onClick={()=>setFBasis(val)} style={{ background:fBasis===val?"rgba(255,255,255,0.12)":"rgba(255,255,255,0.04)", border:`1px solid ${fBasis===val?"rgba(255,255,255,0.3)":"rgba(255,255,255,0.1)"}`, color:fBasis===val?"#f9fbfa":"rgba(255,255,255,0.45)", borderRadius:7, padding:"6px 14px", cursor:"pointer", fontSize:12, fontFamily:"'Roboto Mono',monospace" }}>
                    {label} {val !== "all" && val !== "SPECIMENS" && <span style={{ opacity:0.5 }}>({fmt(basisList.find(b=>b.name===val)?.total||0)})</span>}
                  </button>
                ))}
              </div>
            )}
            {total > 0 && (
              <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:16, marginBottom:24 }}>
                <div style={{ background:"rgba(251,113,133,0.06)", border:"1px solid rgba(251,113,133,0.2)", borderRadius:12, padding:"20px 24px" }}>
                  <div style={{ fontSize:13, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>🏷️ Type Specimens</div>
                  <div style={{ fontFamily:"'Roboto',sans-serif", fontSize:28, fontWeight:700, color:"#e05a2b" }}>{fmt(typeSpecimenCount)}</div>
                  <div style={{ fontSize:12, color:"rgba(255,255,255,0.35)", marginTop:4 }}>{fmt(typesWithoutImg)} without images — highest priority</div>
                  {typeSpecimenCount > 0 && <div style={{ marginTop:10 }}><Bar value={typeSpecimenCount-typesWithoutImg} max={typeSpecimenCount} color="#e05a2b" height={5} /></div>}
                </div>
                <div style={{ background:"rgba(167,139,250,0.06)", border:"1px solid rgba(167,139,250,0.2)", borderRadius:12, padding:"20px 24px" }}>
                  <div style={{ fontSize:13, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>🌐 No Coordinates</div>
                  <div style={{ fontFamily:"'Roboto',sans-serif", fontSize:28, fontWeight:700, color:"#8275ab" }}>{fmt(noCoords)}</div>
                  <div style={{ fontSize:12, color:"rgba(255,255,255,0.35)", marginTop:4 }}>{pct(noCoords,total)}% of records need georeferencing</div>
                  {total > 0 && <div style={{ marginTop:10 }}><Bar value={total-noCoords} max={total} color="#8275ab" height={5} /></div>}
                </div>
                <div style={{ background:"rgba(34,211,238,0.06)", border:"1px solid rgba(34,211,238,0.2)", borderRadius:12, padding:"20px 24px" }}>
                  <div style={{ fontSize:13, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.4)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:8 }}>🧬 Kingdoms</div>
                  <div style={{ display:"flex", flexDirection:"column", gap:6, marginTop:4 }}>
                    {kingdomList.slice(0,4).map((k,i) => (
                      <div key={k.name} style={{ display:"flex", justifyContent:"space-between", alignItems:"center", fontSize:12 }}>
                        <span style={{ color:PALETTE[i], fontFamily:"'Roboto Mono',monospace" }}>{k.name}</span>
                        <span style={{ color:"rgba(255,255,255,0.4)" }}>{fmt(k.total)} · {pct(k.withImage,k.total)}% img</span>
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            )}
            {total > 0 && <FamiliesByKingdom records={filteredRecords} />}
          </div>
        )}

        {/* ══ CATALOGUE ══ */}
        {tab === "catalogue" && (
          <div style={{ animation:"fadeUp 0.3s ease" }}>
            {!scanDone && !csvLoading && (
              <div style={{ textAlign:"center", padding:"80px 0" }}>
                <div style={{ fontSize:48, marginBottom:16 }}>🔗</div>
                <div style={{ fontFamily:"'Roboto',sans-serif", fontSize:24, fontWeight:700, marginBottom:12 }}>
                  {scanning ? "Scan in progress…" : "Full SADC Scan"}
                </div>
                <div style={{ fontSize:14, color:"rgba(255,255,255,0.4)", maxWidth:480, margin:"0 auto 32px", lineHeight:1.7 }}>
                  {scanning ? "Fetching records from GBIF — progress shown above."
                    : <span>Load a <strong style={{ color:"#8275ab", cursor:"pointer" }} onClick={()=>fileInputRef.current?.click()}>GBIF CSV</strong> or run a live scan across all 16 SADC countries.</span>}
                </div>
                {!scanning && (
                  <button type="button" onClick={handleStart} style={{ background:"linear-gradient(135deg,#64b67a,#64b67a)", color:"#0f1a14", border:"none", borderRadius:10, padding:"14px 40px", fontSize:14, fontWeight:700, fontFamily:"'Roboto',sans-serif", cursor:"pointer" }}>
                    → Start Full Scan (all 16 countries)
                  </button>
                )}
              </div>
            )}
            {scanDone && (
              <>
                <div style={{ display:"grid", gridTemplateColumns:"repeat(4,1fr)", gap:12, marginBottom:20 }}>
                  <StatCard icon="📋" label="Total Records" value={fmt(total)}     accent="#8275ab" />
                  <StatCard icon="✅" label="Digitized"     value={fmt(digitized)} accent="#64b67a" />
                  <StatCard icon="🖼️" label="With Images"  value={fmt(withImg)} sub={`${pct(withImg,total)}% coverage`} accent="#8275ab" />
                  <StatCard icon="⏳" label="Pending"       value={fmt(total-digitized-needReview)} accent="#f19b41" />
                </div>
                <div style={{ display:"flex", gap:12, marginBottom:16, flexWrap:"wrap", alignItems:"center" }}>
                  <input value={search} onChange={e=>setSearch(e.target.value)} placeholder="Search catalogue no. or taxon…"
                    style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, padding:"9px 16px", color:"#f9fbfa", fontSize:13, fontFamily:"'Roboto Mono',monospace", width:280 }} />
                  <select value={fStatus} onChange={e=>setFStatus(e.target.value)} style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, padding:"9px 14px", color:"#f9fbfa", fontSize:13, fontFamily:"'Roboto Mono',monospace", cursor:"pointer" }}>
                    {[["all","All Status"],["digitized","Digitized"],["pending","Pending"],["needs_review","Needs Review"]].map(([v,l])=><option key={v} value={v} style={{ background:"#1a1e24" }}>{l}</option>)}
                  </select>
                  <select value={fInst} onChange={e=>setFInst(e.target.value)} style={{ background:"rgba(255,255,255,0.05)", border:"1px solid rgba(255,255,255,0.1)", borderRadius:8, padding:"9px 14px", color:"#f9fbfa", fontSize:13, fontFamily:"'Roboto Mono',monospace", cursor:"pointer" }}>
                    {[["all","All Institutions"],...instList.slice(0,30).map(i=>[i.code,i.code])].map(([v,l])=><option key={v} value={v} style={{ background:"#1a1e24" }}>{l}</option>)}
                  </select>
                  <span style={{ marginLeft:"auto", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)" }}>{fmt(filtered.length)} / {fmt(total)} shown</span>
                </div>
                <div style={{ background:"rgba(255,255,255,0.02)", border:"1px solid rgba(255,255,255,0.07)", borderRadius:12, overflow:"hidden" }}>
                  <div style={{ display:"grid", gridTemplateColumns:"1.2fr 2fr 1.2fr 1fr 1fr 0.7fr 1fr", padding:"12px 20px", borderBottom:"1px solid rgba(255,255,255,0.07)", fontSize:11, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.08em" }}>
                    {["Cat. No.","Taxon","Family","Institution","Year","Imgs","Status"].map(h=><div key={h}>{h}</div>)}
                  </div>
                  {filtered.length === 0 && <div style={{ textAlign:"center", padding:"40px", color:"rgba(255,255,255,0.3)", fontSize:13 }}>No records match.</div>}
                  {filtered.slice(0,500).map((r,i) => (
                    <div key={r.catNum+i} onClick={()=>setSelected(selected?.catNum===r.catNum?null:r)}
                      style={{ display:"grid", gridTemplateColumns:"1.2fr 2fr 1.2fr 1fr 1fr 0.7fr 1fr", padding:"13px 20px", borderBottom:i<Math.min(filtered.length,500)-1?"1px solid rgba(255,255,255,0.04)":"none", cursor:"pointer", background:selected?.catNum===r.catNum?"rgba(74,222,128,0.05)":"transparent", transition:"background 0.12s", fontSize:13 }}
                      onMouseEnter={e=>{ if(selected?.catNum!==r.catNum) e.currentTarget.style.background="rgba(255,255,255,0.03)"; }}
                      onMouseLeave={e=>{ e.currentTarget.style.background=selected?.catNum===r.catNum?"rgba(74,222,128,0.05)":"transparent"; }}
                    >
                      <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#8275ab" }}>{r.catNum}</div>
                      <div style={{ fontStyle:"italic" }}>{r.taxon}</div>
                      <div style={{ color:"rgba(255,255,255,0.55)", fontSize:12 }}>{r.family}</div>
                      <div style={{ color:"rgba(255,255,255,0.55)", fontFamily:"'Roboto Mono',monospace", fontSize:12 }}>{r.institution}</div>
                      <div style={{ color:"rgba(255,255,255,0.4)", fontFamily:"'Roboto Mono',monospace", fontSize:12 }}>{r.year}</div>
                      <ImgCell hasImage={r.hasImage} count={r.imageCount} />
                      <StatusBadge status={r.status} />
                    </div>
                  ))}
                  {filtered.length > 500 && (
                    <div style={{ padding:"14px 20px", fontSize:12, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.3)", textAlign:"center", borderTop:"1px solid rgba(255,255,255,0.06)" }}>
                      Showing 500 of {fmt(filtered.length)} — use filters to narrow down.
                    </div>
                  )}
                </div>
                {selected && (
                  <div style={{ marginTop:16, background:"rgba(74,222,128,0.04)", border:"1px solid rgba(74,222,128,0.2)", borderRadius:12, padding:"24px", animation:"fadeUp 0.2s ease" }}>
                    <div style={{ display:"flex", justifyContent:"space-between", marginBottom:16 }}>
                      <div>
                        <div style={{ fontFamily:"'Roboto',sans-serif", fontWeight:700, fontSize:18, fontStyle:"italic" }}>{selected.taxon}</div>
                        <div style={{ fontFamily:"'Roboto Mono',monospace", fontSize:12, color:"#8275ab", marginTop:4 }}>{selected.catNum}</div>
                      </div>
                      <button type="button" onClick={()=>setSelected(null)} style={{ background:"rgba(255,255,255,0.08)", border:"none", color:"#f9fbfa", borderRadius:6, padding:"4px 12px", cursor:"pointer", fontSize:13 }}>✕</button>
                    </div>
                    <div style={{ display:"grid", gridTemplateColumns:"repeat(3,1fr)", gap:16, marginBottom:16 }}>
                      {[["Family",selected.family],["Institution",selected.institution],["Collector",selected.collector],["Year",selected.year],["Locality",selected.locality],["Images",selected.imageCount||"None"]].map(([k,v])=>(
                        <div key={k}>
                          <div style={{ fontSize:10, fontFamily:"'Roboto Mono',monospace", color:"rgba(255,255,255,0.35)", textTransform:"uppercase", letterSpacing:"0.08em", marginBottom:4 }}>{k}</div>
                          <div style={{ fontSize:14 }}>{v}</div>
                        </div>
                      ))}
                    </div>
                    <a href={`https://www.gbif.org/occurrence/${selected.gbifKey}`} target="_blank" rel="noopener noreferrer"
                      style={{ background:"#64b67a22", border:"1px solid #64b67a44", color:"#64b67a", borderRadius:7, padding:"8px 18px", fontSize:12, fontFamily:"'Roboto Mono',monospace", textDecoration:"none" }}>
                      View on GBIF ↗
                    </a>
                  </div>
                )}
              </>
            )}
          </div>
        )}

        {/* ══ INSTITUTIONS ══ */}
        {tab === "institutions" && (
          <InstitutionsTab records={safeRecords} scanDone={scanDone} />
        )}


        {/* ══ PROVINCE MAP — kept mounted to preserve Leaflet instance ══ */}
        <div style={{ display: tab === "map" ? "block" : "none", animation: tab === "map" ? "fadeUp 0.2s ease" : "none" }}>
          {!scanDone ? (
            <div style={{ textAlign:"center", padding:"60px 0", color:"rgba(255,255,255,0.3)", fontSize:14 }}>
              <div style={{ fontSize:40, marginBottom:12 }}>🗺️</div>
              Load a CSV or run a GBIF scan to see the province atlas.
            </div>
          ) : (
            <ProvinceTab records={safeRecords} scanDone={scanDone} mapVisitCount={mapVisitCount} />
          )}
        </div>

        {/* ══ TEMPORAL TRENDS ══ */}

        {/* ══ PRIORITY SCORE ══ */}
        {tab === "priority" && <PriorityTab records={safeRecords} scanDone={scanDone} />}

        {/* ══ HEATMAP ══ */}
        {tab === "heatmap" && <HeatmapTab records={safeRecords} scanDone={scanDone} />}

        {/* ══ DIGITISATION TRACKER ══ */}
        {tab === "digtracker" && <DigitisationTrackerTab gbifRecords={safeRecords} />}

      </div>
    </div>
  );
}

const AppWithBoundary = () => <ErrorBoundary><App /></ErrorBoundary>;
export default AppWithBoundary;
