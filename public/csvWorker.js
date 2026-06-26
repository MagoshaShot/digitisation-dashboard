const INST_CODE_MAP = {
  PRE:"SANBI",NBGPRET:"SANBI",SANBI:"SANBI",
  NBG:"NBG",SAM:"SAM",GRA:"GRA",NH:"NH",BOL:"BOL",
  TM:"TM",TMSA:"TM",NMB:"NMB",NMSA:"NMSA",
  AMG:"AMG",AMGS:"AMG",BP:"BP","SAM-PK":"SAM",RC:"RC",
  PPRI:"PPRI",ARC:"ARC",SAMC:"SAM",SAIAB:"SAIAB",
  BULB:"BULB",BNHM:"BNHM",ZIM:"ZIM",MAL:"MAL",
  MOZ:"MOZ",NAM:"NAM",BOT:"BOT",ZAM:"ZAM",TAN:"TAN",ANG:"ANG",
  LMA:"MOZ",MIKU:"MAL",
  K:"K",BM:"BM",E:"E",P:"P",B:"B",M:"M",
  MO:"MO",NY:"NY",US:"US",L:"L",WAG:"WAG",
  BR:"BR",S:"S",C:"C",Z:"Z",COI:"COI",EA:"EA",
};

const PROVINCE_ALIASES = {
  "western cape":"Western Cape","western_cape":"Western Cape","wc":"Western Cape",
  "eastern cape":"Eastern Cape","eastern_cape":"Eastern Cape","ec":"Eastern Cape",
  "northern cape":"Northern Cape","northern_cape":"Northern Cape","nc":"Northern Cape",
  "north west":"North West","north_west":"North West","nw":"North West","northwest":"North West",
  "free state":"Free State","free_state":"Free State","fs":"Free State","vrystaat":"Free State",
  "kwazulu-natal":"KwaZulu-Natal","kwazulu natal":"KwaZulu-Natal","kzn":"KwaZulu-Natal","natal":"KwaZulu-Natal","kwa-zulu natal":"KwaZulu-Natal",
  "gauteng":"Gauteng","gp":"Gauteng","pwv":"Gauteng",
  "limpopo":"Limpopo","lp":"Limpopo","northern transvaal":"Limpopo","northern province":"Limpopo",
  "mpumalanga":"Mpumalanga","mp":"Mpumalanga","eastern transvaal":"Mpumalanga",
  "cape province":"Western Cape","cape town":"Western Cape","cape":"Western Cape","stellenbosch":"Western Cape","paarl":"Western Cape","george":"Western Cape","knysna":"Western Cape","oudtshoorn":"Western Cape","worcester":"Western Cape","hermanus":"Western Cape","mossel bay":"Western Cape","swellendam":"Western Cape",
  "grahamstown":"Eastern Cape","makhanda":"Eastern Cape","port elizabeth":"Eastern Cape","gqeberha":"Eastern Cape","east london":"Eastern Cape","bhisho":"Eastern Cape","uitenhage":"Eastern Cape","graaff-reinet":"Eastern Cape","cradock":"Eastern Cape","queenstown":"Eastern Cape","aliwal north":"Eastern Cape","jeffreys bay":"Eastern Cape","humansdorp":"Eastern Cape","addo":"Eastern Cape","bathurst":"Eastern Cape","peddie":"Eastern Cape","fort beaufort":"Eastern Cape","cathcart":"Eastern Cape","stutterheim":"Eastern Cape",
  "kimberley":"Northern Cape","upington":"Northern Cape","springbok":"Northern Cape","de aar":"Northern Cape","kuruman":"Northern Cape","namaqualand":"Northern Cape","calvinia":"Northern Cape","prieska":"Northern Cape","britstown":"Northern Cape",
  "mmabatho":"North West","rustenburg":"North West","potchefstroom":"North West","klerksdorp":"North West","mahikeng":"North West","zeerust":"North West","brits":"North West",
  "bloemfontein":"Free State","welkom":"Free State","kroonstad":"Free State","bethlehem":"Free State","phuthaditjhaba":"Free State","parys":"Free State","sasolburg":"Free State",
  "durban":"KwaZulu-Natal","pietermaritzburg":"KwaZulu-Natal","ulundi":"KwaZulu-Natal","richards bay":"KwaZulu-Natal","newcastle":"KwaZulu-Natal","empangeni":"KwaZulu-Natal","eshowe":"KwaZulu-Natal","ladysmith":"KwaZulu-Natal","zululand":"KwaZulu-Natal","drakensberg":"KwaZulu-Natal",
  "johannesburg":"Gauteng","pretoria":"Gauteng","tshwane":"Gauteng","soweto":"Gauteng","ekurhuleni":"Gauteng","centurion":"Gauteng","midrand":"Gauteng","sandton":"Gauteng","krugersdorp":"Gauteng","benoni":"Gauteng","springs":"Gauteng","germiston":"Gauteng",
  "polokwane":"Limpopo","tzaneen":"Limpopo","thohoyandou":"Limpopo","bela-bela":"Limpopo","mokopane":"Limpopo","louis trichardt":"Limpopo","musina":"Limpopo","phalaborwa":"Limpopo","nylstroom":"Limpopo","thabazimbi":"Limpopo","warmbaths":"Limpopo",
  "nelspruit":"Mpumalanga","mbombela":"Mpumalanga","witbank":"Mpumalanga","emalahleni":"Mpumalanga","secunda":"Mpumalanga","lydenburg":"Mpumalanga","white river":"Mpumalanga","hazyview":"Mpumalanga","barberton":"Mpumalanga","sabie":"Mpumalanga",
  "namibia":"Namibia","windhoek":"Namibia","swakopmund":"Namibia","walvis bay":"Namibia","keetmanshoop":"Namibia","rundu":"Namibia","oshakati":"Namibia","tsumeb":"Namibia","otjiwarongo":"Namibia","katima mulilo":"Namibia","kalahari":"Namibia",
  "mozambique":"Mozambique","maputo":"Mozambique","beira":"Mozambique","chimoio":"Mozambique","nampula":"Mozambique","quelimane":"Mozambique","tete":"Mozambique","lichinga":"Mozambique","pemba":"Mozambique","xai-xai":"Mozambique","inhambane":"Mozambique",
  "botswana":"Botswana","gaborone":"Botswana",
  "zimbabwe":"Zimbabwe","harare":"Zimbabwe","bulawayo":"Zimbabwe",
  "zambia":"Zambia","lusaka":"Zambia",
  "malawi":"Malawi","lilongwe":"Malawi",
  "tanzania":"Tanzania","dar es salaam":"Tanzania",
  "angola":"Angola","luanda":"Angola",
  "eswatini":"Eswatini","swaziland":"Eswatini","mbabane":"Eswatini",
  "lesotho":"Lesotho","maseru":"Lesotho",
  "south africa":"South Africa","za":"South Africa","rsa":"South Africa",
};
const PROVINCE_SUBSTRINGS = Object.entries(PROVINCE_ALIASES);

function normaliseProvince(raw) {
  if (!raw || raw === "—") return null;
  const lower = raw.toLowerCase().trim();
  const exact = PROVINCE_ALIASES[lower];
  if (exact) return exact;
  for (const [key, val] of PROVINCE_SUBSTRINGS) {
    if (key.length >= 4 && lower.includes(key)) return val;
  }
  return null;
}


const BIOME_KEYWORDS = {
  "Fynbos":                    ["western cape","cape peninsula","cape town","stellenbosch","paarl","fynbos","cederberg","overberg","hermanus","worcester","swellendam"],
  "Succulent Karoo":           ["namaqualand","richtersveld","succulent karoo","vanrhynsdorp","springbok","port nolloth"],
  "Nama-Karoo":                ["nama karoo","beaufort west","victoria west","hanover","carnarvon","loxton","richmond","fraserburg","upper karoo"],
  "Bushveld/Savanna":          ["limpopo","mpumalanga","north west","bushveld","kruger","waterberg","savanna","polokwane","mokopane","musina","tzaneen","hoedspruit"],
  "Grassland":                 ["gauteng","free state","kwazulu","drakensberg","highveld","grassland","johannesburg","pretoria","bloemfontein","bethlehem"],
  "Albany Thicket":            ["albany","grahamstown","makhanda","uitenhage","addo","thicket","sundays river","kirkwood"],
  "Indian Ocean Coastal Belt": ["durban","indian ocean coastal","kwazulu-natal coast","eshowe","margate","umhlanga","ballito"],
  "Forests":                   ["knysna","george","tsitsikamma","garden route","afromontane","forest","wilderness","plettenberg"],
  "Coastal/Marine":            ["coast","sea","ocean","marine","bay","harbour","beach","atlantic","cape agulhas"],
};

function normaliseKingdom(k) {
  if (!k) return "Other";
  const u = k.toLowerCase();
  if (u==="plantae")  return "Plantae";
  if (u==="animalia") return "Animalia";
  if (u==="fungi")    return "Fungi";
  if (u==="chromista")return "Chromista";
  if (u==="bacteria"||u==="archaea") return "Bacteria/Archaea";
  return "Other";
}

function normaliseInstitution(code) {
  if (!code) return "OTHER";
  const up = code.toUpperCase().trim();
  return INST_CODE_MAP[up] || up;
}

function classifyBiome(loc, prov) {
  const text = ((loc||"")+" "+(prov||"")).toLowerCase();
  for (const [biome,kws] of Object.entries(BIOME_KEYWORDS))
    if (kws.some(k=>text.includes(k))) return biome;
  return "Other / Unknown";
}

function buildIndex(headers) {
  const idx = name => headers.findIndex(h=>h.toLowerCase()===name.toLowerCase());
  return {
    gbifID:idx("gbifID"), sciName:idx("scientificName"), species:idx("species"),
    genus:idx("genus"), family:idx("family"), instCode:idx("institutionCode"),
    collCode:idx("collectionCode"), catNum:idx("catalogNumber"), occID:idx("occurrenceID"),
    recordedBy:idx("recordedBy"), year:idx("year"), province:idx("stateProvince"),
    modified:idx("modified"), dateIdentified:idx("dateIdentified"),
    locality:idx("locality"), county:idx("county"), country:idx("country"),
    countryCode:idx("countryCode"), media:idx("mediaType"), mediaType2:idx("media"),
    hasMedia:idx("hasMedia"), issues:idx("issue"),
    kingdom:idx("kingdom"), typeStatus:idx("typeStatus"), basisOfRecord:idx("basisOfRecord"),
    lat:idx("decimalLatitude"), lon:idx("decimalLongitude"), identifiedBy:idx("identifiedBy"),
    ownerInst:idx("ownerInstitutionCode"), taxonClass:idx("class"),
  };
}

function parseRow(cols, ix) {
  const get = i => (i>=0&&i<cols.length ? cols[i].replace(/^"|"$/g,"").trim() : "");
  const mediaType   = get(ix.media)||get(ix.mediaType2);
  const hasMediaVal = get(ix.hasMedia).toLowerCase();
  const hasImg = mediaType.toLowerCase().includes("stillimage")
              || mediaType.toLowerCase().includes("image")
              || hasMediaVal==="true" || hasMediaVal==="1" || hasMediaVal==="yes";
  const issueStr = get(ix.issues);
  const issues   = issueStr ? issueStr.split(";").map(s=>s.trim()).filter(Boolean) : [];
  const province = get(ix.province);
  const lat=get(ix.lat), lon=get(ix.lon);
  const rawType  = get(ix.typeStatus);
  const typeStatus = (!rawType||rawType.toUpperCase()==="NOTATYPE"||rawType.toUpperCase()==="NA") ? null : rawType;
  return {
    catNum:       get(ix.catNum)||get(ix.occID)||get(ix.gbifID)||"—",
    taxon:        get(ix.sciName)||get(ix.species)||get(ix.genus)||"Unknown",
    family:       get(ix.family)||"—",
    collector:    get(ix.recordedBy)||"—",
    year:         parseInt(get(ix.year))||null,
    modifiedYear:   (()=>{ const m=get(ix.modified);       const y=m?parseInt(m.slice(0,4)):null; return y&&y>1800&&y<2031?y:null; })(),
    identifiedYear: (()=>{ const m=get(ix.dateIdentified); const y=m?parseInt(m.slice(0,4)):null; return y&&y>1800&&y<2031?y:null; })(),
    locality:     province||get(ix.locality)||get(ix.county)||"—",
    country:      get(ix.countryCode)||get(ix.country)||"—",
    localityRaw:  [province, get(ix.locality), get(ix.county), get(ix.country), get(ix.countryCode)].filter(Boolean).join(" | "),
    province:     normaliseProvince([province, get(ix.locality), get(ix.county), get(ix.country), get(ix.countryCode)].filter(Boolean).join(" | ")),
    institution:  normaliseInstitution(get(ix.instCode)||get(ix.collCode)),
    ownerInst:    normaliseInstitution(get(ix.ownerInst)||get(ix.instCode)||get(ix.collCode)),
    collectionCode: get(ix.collCode)||"—",
    hasImage:     hasImg, imageCount:hasImg?1:0,
    issues, gbifKey:get(ix.gbifID),
    status:       hasImg?"digitized":issues.length?"needs_review":"pending",
    biome:        classifyBiome(get(ix.locality)||get(ix.county)||"", province),
    kingdom:      normaliseKingdom(get(ix.kingdom)),
    typeStatus, basisOfRecord:get(ix.basisOfRecord)||"UNKNOWN",
    hasCoords:    !!(lat&&lon),
    lat:          lat ? parseFloat(lat) : null,
    lng:          lon ? parseFloat(lon) : null,
    identifiedBy:get(ix.identifiedBy)||"—",
    taxonClass:   get(ix.taxonClass)||"—",
  };
}

const BATCH_SIZE = 10000;
const NEWLINE = 10; // ASCII \n

// Count newlines by scanning raw bytes — fast, no string allocation
async function countLines(file) {
  const reader = file.stream().getReader();
  let count = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    for (let i = 0; i < value.length; i++) {
      if (value[i] === NEWLINE) count++;
    }
  }
  return count; // includes header line, so record count = count - 1
}

self.onmessage = async (e) => {
  const { file, url } = e.data;
  try {
    // ── Step 1: count total lines (file upload only, fast byte scan) ──
    let total = 0;
    if (file) {
      self.postMessage({ type:"counting" });
      const lineCount = await countLines(file);
      total = Math.max(0, lineCount - 1); // subtract header
      self.postMessage({ type:"total", total });
    }

    // ── Step 2: stream and parse ──
    let ix = null, batch = [], loaded = 0;

    const processLine = (line) => {
      if (!line.trim()) return;
      if (ix === null) {
        const sep = line.includes("\t") ? "\t" : ",";
        const headers = line.split(sep).map(h=>h.trim().replace(/^"|"$/g,""));
        ix = { sep, index: buildIndex(headers) };
        return;
      }
      batch.push(parseRow(line.split(ix.sep), ix.index));
      loaded++;
    };

    const flush = () => {
      if (batch.length === 0) return;
      self.postMessage({ type:"batch", batch, loaded, total });
      batch = [];
    };

    let stream;
    if (url) {
      const resp = await fetch(url);
      if (!resp.ok) throw new Error(`HTTP ${resp.status} fetching ${url}`);
      stream = resp.body;
    } else {
      stream = file.stream();
    }

    const reader = stream.getReader();
    const decoder = new TextDecoder("utf-8");
    let leftover = "";

    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        if (leftover.trim()) processLine(leftover);
        break;
      }
      const chunk = decoder.decode(value, { stream: true });
      const lines = (leftover + chunk).split(/\r?\n/);
      leftover = lines.pop();
      for (const line of lines) processLine(line);
      if (batch.length >= BATCH_SIZE) flush();
    }

    if (batch.length > 0) {
      self.postMessage({ type:"batch", batch, loaded, total: loaded });
      batch = [];
    }
    self.postMessage({ type:"done", batch:[], loaded, total: loaded });

  } catch(err) {
    self.postMessage({ type:"error", error:err.message });
  }
};
