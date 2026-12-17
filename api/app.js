// Aplikasi Belajar (versi publik standalone) - API serverless untuk Vercel.
// Penyimpanan bersama: Upstash Redis REST (env UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN).
// Tanpa env itu, dipakai memori sementara HANYA untuk tes lokal (tidak awet, tidak terbagi antar server).
// Tutor AI: Groq (env GROQ_API_KEY bersama, atau kunci sendiri per pengguna/akun)
// atau Gemini (kunci sendiri per pengguna/akun). Semua kunci hanya di server,
// tidak pernah dikirim kembali ke frontend.

const crypto = require("crypto");

const UPSTASH_URL = (process.env.UPSTASH_REDIS_REST_URL || "").replace(/\/$/, "");
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const USE_UPSTASH = Boolean(UPSTASH_URL && UPSTASH_TOKEN);
const REVEAL_PAUSE_MS = Math.max(1000, Number(process.env.QUIZ_REVEAL_PAUSE_SEC || 10) * 1000);

// ---------- lapisan penyimpanan ----------
const mem = { kv: new Map(), lists: new Map(), exp: new Map() };

async function redisPipeline(commands) {
  const res = await fetch(UPSTASH_URL + "/pipeline", {
    method: "POST",
    headers: { Authorization: "Bearer " + UPSTASH_TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(commands),
  });
  if (!res.ok) throw new Error("Upstash error " + res.status);
  const data = await res.json();
  // Pipeline Upstash bisa HTTP 200 tapi per-perintah error; jangan diam-diam
  // menganggap sesi/data tersimpan padahal SET-nya gagal.
  const gagal = Array.isArray(data) && data.find((d) => d && d.error);
  if (gagal) throw new Error("Upstash error: " + gagal.error);
  return data.map((d) => d.result);
}

async function storeGet(key) {
  if (USE_UPSTASH) {
    const [v] = await redisPipeline([["GET", key]]);
    return v ? JSON.parse(v) : null;
  }
  if (mem.exp.has(key) && mem.exp.get(key) <= Date.now()) {
    mem.kv.delete(key); mem.exp.delete(key); return null;
  }
  return mem.kv.has(key) ? JSON.parse(mem.kv.get(key)) : null;
}
async function storeSet(key, value) {
  if (USE_UPSTASH) await redisPipeline([["SET", key, JSON.stringify(value)]]);
  else { mem.kv.set(key, JSON.stringify(value)); mem.exp.delete(key); }
}
async function storeSetEx(key, value, ttlSec) {
  if (USE_UPSTASH) await redisPipeline([["SET", key, JSON.stringify(value), "EX", String(ttlSec)]]);
  else {
    mem.kv.set(key, JSON.stringify(value));
    mem.exp.set(key, Date.now() + ttlSec * 1000);
  }
}
async function storeDel(key) {
  if (USE_UPSTASH) await redisPipeline([["DEL", key]]);
  else { mem.kv.delete(key); mem.lists.delete(key); mem.exp.delete(key); }
}
async function listPush(key, value) {
  if (USE_UPSTASH) await redisPipeline([["RPUSH", key, JSON.stringify(value)]]);
  else {
    if (!mem.lists.has(key)) mem.lists.set(key, []);
    mem.lists.get(key).push(JSON.stringify(value));
  }
}
async function listRange(key, start, stop) {
  if (USE_UPSTASH) {
    const [arr] = await redisPipeline([["LRANGE", key, String(start), String(stop)]]);
    return (arr || []).map((s) => JSON.parse(s));
  }
  const arr = mem.lists.get(key) || [];
  const s = start < 0 ? Math.max(0, arr.length + start) : start;
  const e = stop < 0 ? arr.length + stop : Math.min(stop, arr.length - 1);
  return arr.slice(s, e + 1).map((x) => JSON.parse(x));
}
async function listPopAll(key) {
  if (USE_UPSTASH) {
    const [arr] = await redisPipeline([["LPOP", key, "100"]]);
    if (!arr) return [];
    return (Array.isArray(arr) ? arr : [arr]).map((s) => JSON.parse(s));
  }
  const arr = mem.lists.get(key) || [];
  mem.lists.set(key, []);
  return arr.map((x) => JSON.parse(x));
}
async function storeGetMany(keys) {
  if (!keys.length) return [];
  if (USE_UPSTASH) {
    const results = await redisPipeline(keys.map((k) => ["GET", k]));
    return results.map((v) => (v ? JSON.parse(v) : null));
  }
  return keys.map((k) => (mem.kv.has(k) ? JSON.parse(mem.kv.get(k)) : null));
}

// ---------- util ----------
const now = () => Date.now();
const uid = () => crypto.randomBytes(9).toString("hex");
function roomCode() {
  const chars = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
  let c = "";
  for (let i = 0; i < 6; i++) c += chars[crypto.randomInt(chars.length)];
  return c;
}
const clean = (s, max) => String(s == null ? "" : s).trim().slice(0, max || 500);
function fail(res, status, message, extra) {
  res.statusCode = status;
  res.setHeader("Content-Type", "application/json");
  res.end(JSON.stringify(Object.assign({ ok: false, error: message }, extra || {})));
}
function ok(res, data) {
  res.statusCode = 200;
  res.setHeader("Content-Type", "application/json");
  res.end(JSON.stringify(Object.assign({ ok: true }, data)));
}

const roomKey = (code) => "ab:room:" + code;
const partKey = (code, pid) => "ab:part:" + code + ":" + pid;
const msgsKey = (code) => "ab:msgs:" + code;
const quizKey = (code) => "ab:quiz:" + code;
const progKey = (code, quizId, pid) => "ab:qprog:" + code + ":" + quizId + ":" + pid;
const reactKey = (code, msgId) => "ab:react:" + code + ":" + msgId;
const sigKey = (code, pid) => "ab:sig:" + code + ":" + pid;
const rankKey = (code) => "ab:rank:" + code;

async function getRoomMeta(code) {
  return storeGet(roomKey(code));
}
async function getParticipants(room) {
  const parts = await storeGetMany(room.participantIds.map((pid) => partKey(room.code, pid)));
  return parts.filter(Boolean);
}
async function requireMember(code, pid) {
  const room = await getRoomMeta(code);
  if (!room) throw { status: 404, message: "Ruang tidak ditemukan. Cek lagi kode undangannya." };
  if (!room.participantIds.includes(pid)) throw { status: 403, message: "Kamu belum gabung ruang ini." };
  return room;
}
async function touchParticipant(code, pid, patch) {
  const p = await storeGet(partKey(code, pid));
  if (!p) return null;
  Object.assign(p, patch || {}, { lastSeen: now() });
  await storeSet(partKey(code, pid), p);
  return p;
}
async function appendMessage(code, msg) {
  const m = Object.assign({ id: uid(), at: now() }, msg);
  await listPush(msgsKey(code), m);
  return m;
}

// ---------- Otak AI: Groq & Gemini ----------
// Pilihan provider datang dari frontend (body.provider: "groq" | "gemini").
// Gemini selalu pakai kunci pengguna sendiri (lokal yang dikirim sekali per
// permintaan, atau kunci akun terenkripsi). Pindah otomatis ke Groq hanya
// bila pengguna menyalakan toggle-nya (body.fallbackGroq), dan jawabannya
// diberi catatan supaya tidak diam-diam berganti provider.
const aiProvider = (body) => (body && body.provider === "gemini" ? "gemini" : "groq");
const aiDeep = (body) => Boolean(body && body.deep);
const aiFallback = (body) => Boolean(body && body.fallbackGroq);
const aiCepat = (body) => Boolean(body && body.cepat) && !aiDeep(body);
// Model Gemini yang boleh dipilih pengguna dari aplikasi (body.geminiModel).
// Model lain yang dikirim frontend tidak dipakai; jatuh ke bawaan/env,
// supaya aplikasi tidak bisa disuruh memanggil model sembarangan.
const MODEL_GEMINI_DIIZINKAN = ["gemini-3.8-flash", "gemini-4-hydrogen"];
const NAMA_MODEL_GEMINI = {
  "gemini-3.8-flash": "Gemini 3.8 Flash",
  "gemini-4-hydrogen": "Gemini 4 Hydrogen",
};
function modelGemini(body) {
  const dipilih = body && typeof body.geminiModel === "string" ? body.geminiModel.trim() : "";
  if (MODEL_GEMINI_DIIZINKAN.includes(dipilih)) return dipilih;
  return (process.env.GEMINI_MODEL || "gemini-3.8-flash").trim();
}
// Soal ringan: pendek, bukan soal sulit, mode penjelasan biasa -> token kecil.
function tandaiCepat(body, teks, mode) {
  if (aiDeep(body) || (mode && mode !== "jelaskan")) return false;
  const t = String(teks || "").trim();
  if (!t || t.length > 220 || deteksiSoalSulit(t, body && body.subject)) return false;
  if ((t.match(/\?/g) || []).length > 1) return false;
  body.cepat = true;
  return true;
}

// Deteksi soal sulit: otomatis pakai berpikir mendalam walau toggle mati,
// supaya soal hitungan/pembuktian tidak dijawab asal cepat. Soal ringan
// (sapaan, definisi singkat, hitungan sederhana) tetap mode biasa hemat kuota.
const KATA_SULIT = /(integral|turunan|diferensial|limit fungsi|matriks|determinan|vektor|probabilitas|peluang|kombinasi|permutasi|logaritma|trigonometri|persamaan kuadrat|sistem persamaan|pembuktian|buktikan|induksi matematika|deret|barisan geometri|fungsi kuadrat|grafik fungsi|stoikiometri|mol |molaritas|redoks|oksidasi|elektrolisis|asam basa|ph larutan|kesetimbangan kimia|laju reaksi|momentum|impuls|hukum newton|energi kinetik|energi potensial|usaha dan energi|gerak parabola|gelombang|listrik dinamis|rangkaian listrik|hukum ohm|medan magnet|induksi elektromagnetik|termodinamika|fluida|tekanan hidrostatis|silogisme|logika proposisi|tabel kebenaran|algoritma|rekursi|integral|derivative|calculus|probability|stoichiometry|prove that|证明|积分|导数|概率|方程组)/i;
const KATA_HITUNG = /(hitung|tentukan|carilah|selesaikan|berapa (besar|nilai|hasil|jumlah|kecepatan|gaya|massa|volume|luas|keliling)|diketahui|ditanya|solve|calculate|find the|求|计算)/i;
function deteksiSoalSulit(teks, subject) {
  const t = String(teks || "");
  if (!t.trim()) return false;
  let skor = 0;
  if (KATA_SULIT.test(t)) skor += 3;
  if (KATA_HITUNG.test(t)) skor += 1;
  // Persamaan/ekspresi: ada variabel + operator + angka, atau banyak angka.
  if (/[a-zA-Z]\s*[-+*/^=<>]/.test(t) && /\d/.test(t)) skor += 2;
  if ((t.match(/\d+(?:[.,]\d+)?/g) || []).length >= 4) skor += 1;
  if (/[=<>≤≥√π^]/.test(t) && /\d/.test(t)) skor += 1;
  // Pelajaran hitungan + ada angka/persamaan cenderung butuh langkah teliti.
  if (/(matematika|fisika|kimia|math|physics|chemistry)/i.test(subject || "") && /\d/.test(t)) skor += 1;
  // Pertanyaan panjang / banyak bagian.
  if (t.length > 600) skor += 2;
  else if (t.length > 350) skor += 1;
  if ((t.match(/\?/g) || []).length >= 3) skor += 1;
  if (/\b(a|b|c|d)\)/i.test(t) && t.length > 200) skor += 1;
  return skor >= 3;
}
// Nyalakan deep di body bila soal sulit dan toggle belum nyala.
// Mengembalikan true bila deep otomatis yang dipakai (buat catatan/indikator).
function deepOtomatis(body, teks, subject) {
  if (aiDeep(body)) return false;
  if (!deteksiSoalSulit(teks, subject)) return false;
  body.deep = true;
  body.deepAuto = true;
  return true;
}
const CATATAN_DEEP_AUTO = {
  id: "\n\nCatatan: soal ini terdeteksi sulit, jadi mode berpikir mendalam otomatis dipakai biar jawabannya lebih teliti.",
  en: "\n\nNote: this question looked difficult, so deep-thinking mode was used automatically for a more careful answer.",
  zh: "\n\n注：这道题看起来较难，已自动使用深度思考模式，以便回答更仔细。",
};


// ---------- jatah AI bersama per perangkat ----------
// Orang awam tidak perlu ambil API key: kunci bersama tetap di server,
// tiap perangkat dapat jatah harian (bawaan 100, foto soal hitung 2;
// batas per IP bawaan 300). Kunci sendiri (Groq/Gemini, lokal atau
// akun) tidak kena jatah ini,
// dan jawaban dari cache frontend tidak pernah sampai ke sini.
// Ada Upstash: hitungan disimpan di Redis (pasti, TTL sampai besok
// tengah malam WIB). Tanpa Upstash: hitungan memori server
// per perangkat + per IP, digabung klaim hitungan lokal frontend
// (ambil yang terbesar) — sifatnya perkiraan, UI bilang begitu.
const JATAH_BATAS = Math.min(500, Math.max(1,
  Number(process.env.JATAH_AI_PER_DEVICE) || 100));
const JATAH_IP_BATAS = Math.min(5000, Math.max(JATAH_BATAS,
  Number(process.env.JATAH_AI_PER_IP) || JATAH_BATAS * 3));
const memJatah = new Map(); // kunci -> { n, exp }
function tanggalWIB(ts) {
  return new Date(ts + 7 * 3600 * 1000).toISOString().slice(0, 10);
}
function detikSampaiBesokWIB(ts) {
  const d = new Date(ts + 7 * 3600 * 1000);
  const besok = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1) - 7 * 3600 * 1000;
  return Math.max(60, Math.ceil((besok - ts) / 1000));
}
const hashJatah = (x) => crypto.createHash("sha256").update(String(x)).digest("hex").slice(0, 32);
function kunciJatah(body) {
  const tgl = tanggalWIB(now());
  const dev = typeof body.deviceId === "string" && /^[A-Za-z0-9_-]{16,80}$/.test(body.deviceId)
    ? body.deviceId : "tanpa-id:" + (body._ip || "tanpa-ip");
  return {
    device: "ab:jatah:" + tgl + ":" + hashJatah(dev),
    ip: body._ip ? "ab:jatah-ip:" + tgl + ":" + hashJatah(body._ip) : null,
  };
}
function pesanJatahHabis(body) {
  const b = body && body.bahasa === "en" ? "en" : body && body.bahasa === "zh" ? "zh"
    : body && body.bahasa === "ms" ? "ms" : "id";
  if (b === "ms")
    return "Sembang percuma hari ini sudah habis. Esok akan terisi semula. Kalau nak sambung sekarang, ada pilihan dalam Tetapan lanjutan.";
  return b === "en"
    ? "Free chats are used up today. They refill tomorrow. Want to keep going now? There is an option in Advanced settings."
    : b === "zh"
    ? "今日免费对话已用完，明天会自动恢复。想现在继续的话，高级设置里有选项。"
    : "Chat gratis hari ini sudah habis. Besok terisi lagi ya. Kalau mau lanjut sekarang, ada pilihan di Pengaturan lanjutan.";
}
async function bacaJatah(body) {
  const k = kunciJatah(body);
  const lokal = Math.min(JATAH_BATAS, Math.max(0, Math.floor(Number(body.jatahLokal) || 0)));
  let device = 0, ip = 0;
  if (USE_UPSTASH) {
    const hasil = await redisPipeline([["GET", k.device]].concat(k.ip ? [["GET", k.ip]] : []));
    device = Number(hasil[0]) || 0;
    ip = k.ip ? Number(hasil[1]) || 0 : 0;
  } else {
    const t = now();
    if (memJatah.size > 5000)
      for (const [kk, v] of memJatah) if (v.exp <= t) memJatah.delete(kk);
    const d = memJatah.get(k.device);
    device = d && d.exp > t ? d.n : 0;
    const i = k.ip ? memJatah.get(k.ip) : null;
    ip = i && i.exp > t ? i.n : 0;
  }
  // Klaim lokal frontend hanya boleh menaikkan hitungan (mis. server
  // restart / pindah instance), tidak pernah menurunkannya.
  return { k, device: Math.max(device, lokal), ip };
}
function infoJatah(terpakai) {
  return { terpakai, batas: JATAH_BATAS,
    sisa: Math.max(0, JATAH_BATAS - terpakai), pasti: USE_UPSTASH };
}
// Cek sebelum memanggil AI bersama; lempar 429 ramah bila habis.
async function cekJatahBersama(body, biaya) {
  const { device, ip } = await bacaJatah(body);
  if (device + biaya > JATAH_BATAS || ip + biaya > JATAH_IP_BATAS)
    throw { status: 429, jatahHabis: true, jatah: infoJatah(device),
      message: pesanJatahHabis(body) };
}
// Catat setelah AI bersama benar-benar menjawab (gagal = tidak berkurang).
async function catatJatahBersama(body, biaya) {
  const { k, device, ip } = await bacaJatah(body);
  const baru = device + biaya;
  const ttl = detikSampaiBesokWIB(now());
  if (USE_UPSTASH) {
    const perintah = [["INCRBY", k.device, String(baru - (Number(await redisPipeline([["GET", k.device]]).then((r) => r[0])) || 0) || biaya)],
      ["EXPIRE", k.device, String(ttl)]];
    if (k.ip) perintah.push(["INCRBY", k.ip, String(biaya)], ["EXPIRE", k.ip, String(ttl)]);
    await redisPipeline(perintah);
  } else {
    const exp = now() + ttl * 1000;
    memJatah.set(k.device, { n: baru, exp });
    if (k.ip) memJatah.set(k.ip, { n: ip + biaya, exp });
  }
  body._jatah = infoJatah(baru);
  return body._jatah;
}

async function groqKeyInfo(ownKey, sessionToken) {
  const userKey = typeof ownKey === "string" ? ownKey.trim() : "";
  if (userKey && !/^gsk_[A-Za-z0-9_-]{20,200}$/.test(userKey)) {
    throw { status: 400, message: "Kunci AI sendiri tidak valid. Periksa lagi kunci Groq kamu di menu Otak AI & kunci sendiri." };
  }
  // Kunci per akun: didekripsi di server hanya untuk memanggil Groq atas nama
  // pemilik akun, tidak pernah dikirim kembali ke frontend.
  const accountKey = userKey ? "" : await accountKeyFor(sessionToken, "groq");
  const key = userKey || accountKey || process.env.GROQ_API_KEY || "";
  const bersama = !userKey && !accountKey;
  if (!key) {
    throw {
      status: 503,
      message:
        "Tutor AI belum aktif: masukkan kunci Groq gratis kamu sendiri di menu Otak AI & kunci sendiri.",
    };
  }
  return { key, bersama };
}
async function groqKey(ownKey, sessionToken) {
  return (await groqKeyInfo(ownKey, sessionToken)).key;
}

async function geminiKey(ownKey, sessionToken) {
  const userKey = typeof ownKey === "string" ? ownKey.trim() : "";
  if (userKey && !/^[A-Za-z0-9_-]{20,200}$/.test(userKey)) {
    throw { status: 400, gemini: true, message: "Kunci Gemini tidak valid. Periksa lagi kunci Gemini kamu di menu Otak AI & kunci sendiri." };
  }
  const key = userKey || (await accountKeyFor(sessionToken, "gemini"));
  if (!key) {
    throw {
      status: 503, gemini: true,
      message: "Otak Gemini dipilih, tapi kunci Gemini kamu belum diisi. Isi kunci Gemini gratis dari aistudio.google.com/apikey di menu Otak AI & kunci sendiri, atau pindah lagi ke Groq.",
    };
  }
  return key;
}

async function askGroq(systemPrompt, userPrompt, ownKey, sessionToken, deep, cepat, body, biaya, maxTokens) {
  const { key, bersama } = await groqKeyInfo(ownKey, sessionToken);
  if (bersama && body) await cekJatahBersama(body, biaya || 1);
  const model = process.env.GROQ_MODEL || "openai/gpt-oss-120b";
  let res;
  try {
    res = await fetch("https://api.groq.com/openai/v1/chat/completions", {
      method: "POST",
      headers: { Authorization: "Bearer " + key, "Content-Type": "application/json" },
      body: JSON.stringify({
        model,
        temperature: deep ? 0.5 : 0.6,
        // Berpikir mendalam: reasoning penuh + ruang jawaban lebih besar.
        // Mode biasa: reasoning ringan biar cepat dan hemat kuota.
        reasoning_effort: deep ? "high" : "low",
        max_tokens: deep ? 5120 : cepat ? 700 : (maxTokens || 1536),
        messages: [
          { role: "system", content: systemPrompt },
          { role: "user", content: userPrompt },
        ],
      }),
    });
  } catch {
    throw { status: 502, message: "Tidak bisa menghubungi Tutor AI (Groq). Cek koneksi internet lalu coba lagi." };
  }
  if (!res.ok) {
    const t = await res.text().catch(() => "");
    if (res.status === 401 || res.status === 403)
      throw { status: 502, message: "Kunci AI ditolak Groq. Periksa lagi kunci Groq kamu di menu Otak AI & kunci sendiri." };
    if (res.status === 429)
      throw { status: 502, message: "Kuota Groq lagi habis/terlalu ramai. Tunggu sebentar lalu coba lagi, atau pakai kunci AI sendiri." };
    throw { status: 502, message: "Groq menolak permintaan (" + res.status + "). " + t.slice(0, 200) };
  }
  const data = await res.json();
  if (bersama && body) await catatJatahBersama(body, biaya || 1);
  return (data.choices && data.choices[0] && data.choices[0].message.content) || "";
}

// Panggil Gemini API (generativelanguage.googleapis.com). parts: array part
// Gemini ({text} / {inlineData:{mimeType,data}}).
async function askGemini(systemPrompt, parts, ownKey, sessionToken, deep, cepat, modelPilihan, maxTokens) {
  const key = await geminiKey(ownKey, sessionToken);
  const model = MODEL_GEMINI_DIIZINKAN.includes(modelPilihan)
    ? modelPilihan
    : (process.env.GEMINI_MODEL || "gemini-3.8-flash").trim();
  const namaModel = NAMA_MODEL_GEMINI[model] || model;
  const url = "https://generativelanguage.googleapis.com/v1beta/models/" +
    encodeURIComponent(model) + ":generateContent";
  const buatBody = (pakaiThinking) => {
    const generationConfig = {
      temperature: deep ? 0.5 : 0.6,
      maxOutputTokens: deep ? 8192 : cepat ? 1024 : (maxTokens || 3072),
    };
    // Berpikir mendalam: thinking budget besar bila model/API mendukungnya.
    if (deep && pakaiThinking) generationConfig.thinkingConfig = { thinkingBudget: 16384 };
    return JSON.stringify({
      systemInstruction: { parts: [{ text: systemPrompt }] },
      contents: [{ role: "user", parts }],
      generationConfig,
    });
  };
  let res;
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      res = await fetch(url, {
        method: "POST",
        headers: { "x-goog-api-key": key, "Content-Type": "application/json" },
        body: buatBody(attempt === 0),
      });
    } catch {
      throw { status: 502, gemini: true, message: "Tidak bisa menghubungi Gemini. Cek koneksi internet lalu coba lagi, atau pindah ke Groq di menu Otak AI." };
    }
    if (res.ok) break;
    const t = await res.text().catch(() => "");
    // Model yang tidak mendukung thinkingConfig: coba sekali lagi tanpa itu.
    if (deep && attempt === 0 && res.status === 400 && /thinking/i.test(t)) continue;
    if (res.status === 429)
      throw { status: 502, gemini: true, quota: true, message: "Kuota gratis " + namaModel + " kamu lagi habis/terlalu ramai (kuota gratisnya memang kecil, sekitar 20 chat per hari). Tunggu sampai kuota pulih, ganti model Gemini di menu Otak AI, atau pindah ke Groq." };
    if (res.status === 400 && /api.?key/i.test(t))
      throw { status: 502, gemini: true, message: "Kunci Gemini ditolak. Periksa lagi kunci Gemini kamu di menu Otak AI & kunci sendiri (buat di aistudio.google.com/apikey)." };
    if (res.status === 401 || res.status === 403)
      throw { status: 502, gemini: true, message: "Kunci Gemini ditolak (" + res.status + "). Periksa lagi kunci Gemini kamu, atau pindah ke Groq." };
    throw { status: 502, gemini: true, message: "Gemini menolak permintaan (" + res.status + "). " + t.slice(0, 200) };
  }
  const data = await res.json().catch(() => ({}));
  const cand = data.candidates && data.candidates[0];
  const text = ((cand && cand.content && cand.content.parts) || [])
    .map((part) => part.text || "").join("").trim();
  if (!text) {
    const alasan = cand && cand.finishReason ? " (" + cand.finishReason + ")" : "";
    throw { status: 502, gemini: true, message: "Gemini tidak memberi jawaban" + alasan + ". Coba lagi, atau pindah ke Groq di menu Otak AI." };
  }
  return text;
}

// Satu pintu untuk semua aksi AI teks. Mengembalikan { text, provider, note };
// note terisi hanya bila fallback ke Groq benar-benar dipakai.
async function askAI(systemPrompt, userPrompt, body, opsi) {
  const maxTokens = opsi && Number(opsi.maxTokens) > 0 ? Number(opsi.maxTokens) : null;
  const deep = aiDeep(body);
  if (aiProvider(body) === "gemini") {
    try {
      const text = await askGemini(systemPrompt, [{ text: userPrompt }],
        body.geminiKey, body.sessionToken, deep, aiCepat(body), modelGemini(body), maxTokens);
      return { text, provider: "gemini", note: "" };
    } catch (e) {
      if (!aiFallback(body)) throw e;
      try {
        const text = await askGroq(systemPrompt, userPrompt, body.groqKey, body.sessionToken, deep, aiCepat(body), body, 1, maxTokens);
        return { text, provider: "groq",
          note: "\n\nCatatan: Gemini lagi tidak bisa dipakai (" + (e.message || "error") +
            ") Jadi jawaban ini pakai Groq, karena mode otomatis pindah ke Groq kamu nyalakan." };
      } catch (e2) {
        throw { status: 502, message: (e.message || "Gemini gagal.") +
          " Otomatis pindah ke Groq juga gagal: " + (e2.message || "Groq gagal.") };
      }
    }
  }
  const text = await askGroq(systemPrompt, userPrompt, body.groqKey, body.sessionToken, deep, aiCepat(body), body, 1, maxTokens);
  return { text, provider: "groq", note: "" };
}

// Tutor AI membaca gambar soal (Groq vision atau Gemini multimodal).
async function askAIVision(systemPrompt, userText, imageDataUrl, body) {
  if (typeof imageDataUrl !== "string" ||
      !/^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+/=]+$/.test(imageDataUrl))
    throw { status: 400, message: "Gambar tidak valid. Coba foto atau upload ulang gambar soalnya (JPG/PNG)." };
  if (imageDataUrl.length > 1800000)
    throw { status: 413, message: "Gambar terlalu besar. Coba foto ulang dari jarak lebih dekat atau pakai gambar yang lebih kecil." };
  const deep = aiDeep(body);
  if (aiProvider(body) === "gemini") {
    const cocok = imageDataUrl.match(/^data:(image\/(?:jpeg|png|webp));base64,(.+)$/);
    try {
      const text = await askGemini(systemPrompt,
        [{ text: userText }, { inlineData: { mimeType: cocok[1], data: cocok[2] } }],
        body.geminiKey, body.sessionToken, deep, aiCepat(body), modelGemini(body));
      if (!text.trim())
        throw { status: 502, gemini: true, message: "Gemini tidak bisa membaca soal di foto itu. Coba foto lebih dekat, terang, dan tidak miring." };
      return { text, provider: "gemini", note: "" };
    } catch (e) {
      if (!aiFallback(body)) throw e;
      const hasil = await askGroqVision(systemPrompt, userText, imageDataUrl, body, deep);
      return { text: hasil, provider: "groq",
        note: "\n\nCatatan: Gemini lagi tidak bisa dipakai (" + (e.message || "error") +
          ") Jadi foto ini dibaca Groq, karena mode otomatis pindah ke Groq kamu nyalakan." };
    }
  }
  const text = await askGroqVision(systemPrompt, userText, imageDataUrl, body, deep);
  return { text, provider: "groq", note: "" };
}

async function askGroqVision(systemPrompt, userText, imageDataUrl, body, deep) {
  const { key, bersama } = await groqKeyInfo(body.groqKey, body.sessionToken);
  if (bersama) await cekJatahBersama(body, 2);
  const model = process.env.GROQ_VISION_MODEL || "qwen/qwen3.8-27b";
  let res;
  for (let attempt = 0; attempt < 2; attempt++) {
  try {
    res = await fetch("https://api.groq.com/openai/v1/chat/completions", {
      method: "POST",
      headers: { Authorization: "Bearer " + key, "Content-Type": "application/json" },
      body: JSON.stringify({
        model,
        temperature: 0.4,
        max_tokens: deep ? 3000 : 1600,
        reasoning_effort: deep ? "high" : "none",
        messages: [
          { role: "system", content: systemPrompt },
          { role: "user", content: [
            { type: "text", text: userText },
            { type: "image_url", image_url: { url: imageDataUrl } },
          ] },
        ],
      }),
    });
  } catch (e) {
    throw { status: 502, message: "Tidak bisa menghubungi Tutor AI buat membaca foto. Cek koneksi internet lalu coba lagi." };
  }
  if (res.status !== 429 || attempt === 1) break;
  await res.text().catch(() => "");
  await new Promise((r) => setTimeout(r, 4000));
  }
  if (!res.ok) {
    await res.text().catch(() => "");
    if (res.status === 401 || res.status === 403)
      throw { status: 502, message: "Kunci AI ditolak Groq. Periksa lagi kunci Groq kamu di menu Otak AI & kunci sendiri." };
    if (res.status === 413)
      throw { status: 413, message: "Gambar terlalu besar buat Tutor AI. Coba foto ulang lebih dekat biar soalnya jelas tapi file-nya kecil." };
    if (res.status === 429)
      throw { status: 502, message: "Kuota Tutor AI lagi habis/terlalu ramai. Tunggu sebentar lalu coba lagi, atau pakai kunci AI sendiri." };
    throw { status: 502, message: "Tutor AI gagal membaca foto soal (Groq " + res.status + "). Coba lagi sebentar lagi." };
  }
  const data = await res.json();
  const reply = (data.choices && data.choices[0] && data.choices[0].message.content) || "";
  if (!reply.trim())
    throw { status: 502, message: "Tutor AI tidak bisa membaca soal di foto itu. Coba foto lebih dekat, terang, dan tidak miring." };
  if (bersama) await catatJatahBersama(body, 2);
  return reply;
}

const MODE_PROMPT = {
  jelaskan: "Jelaskan materi bertahap dari yang paling dasar, pakai contoh sehari-hari yang dekat dengan siswa, lalu contoh soal singkat bila cocok. Akhiri dengan rangkuman 1-2 kalimat.",
  pr: "Bantu PR dengan membimbing, bukan mengerjakan untuk siswa. Mulai dari memahami soal dan langkah pertama beserta alasannya, lalu ajukan satu pertanyaan cek singkat supaya siswa mencoba langkah berikutnya. Jangan langsung kasih jawaban akhir di awal; jawaban akhir baru diberikan setelah siswa menjawab pertanyaan cek, bilang masih bingung/minta jawaban, atau langkahnya sudah sampai akhir. Kalau siswa salah, tunjukkan letak kelirunya dengan ramah dan beri petunjuk, bukan langsung membetulkan semuanya.",
  kuis: "Buat kuis 5 soal pilihan ganda (A-D) tentang topik ini. Tulis semua soal dulu, kunci jawaban + pembahasan singkat taruh paling bawah terpisah.",
  latihan: "Buat 5 soal latihan bertingkat dari mudah ke sulit, lalu pembahasannya di bawah.",
  rangkum: "Rangkum materi/teks ini jadi poin-poin penting yang gampang dihafal, kelompokkan per subtopik bila materinya panjang.",
  flashcard: "Buat flashcard format 'Tanya: ...' lalu 'Jawab: ...' untuk tiap kartu, 8 kartu.",
};

const LEVEL_PROMPT = {
  SD: "Pakai kata yang sangat sederhana dan kalimat pendek, contoh benda sehari-hari, hindari istilah teknis; kalau harus memakai istilah, jelaskan artinya dengan bahasa anak.",
  SMP: "Pakai bahasa sederhana, jelaskan istilah baru saat pertama muncul, dan hubungkan materi dengan contoh yang dikenal siswa SMP.",
  SMA: "Boleh memakai istilah pelajaran yang baku, tapi tetap jelaskan konsep sulit dengan analogi atau contoh sebelum masuk rumus.",
  SMK: "Boleh memakai istilah baku, dan kaitkan materi dengan praktik/kejuruan atau dunia kerja bila relevan.",
  Kuliah: "Boleh memakai istilah teknis dan pembahasan yang lebih dalam, tetap runtut dan tunjukkan alasan di balik tiap langkah.",
};

// Bahasa jawaban mengikuti pilihan bahasa aplikasi (payload.bahasa dari frontend).
const bahasaJawaban = (body) =>
  body && body.bahasa === "en" ? "en" : body && body.bahasa === "zh" ? "zh"
  : body && body.bahasa === "ms" ? "ms" : "id";
const BAHASA_PROMPT = {
  id: " BAHASA JAWABAN WAJIB: Bahasa Indonesia penuh, jelas dan ramah. Semua judul bagian, langkah, contoh, dan jawaban akhir dalam Bahasa Indonesia.",
  en: " MANDATORY ANSWER LANGUAGE: English only. Write the ENTIRE reply in clear, friendly English - every heading, step, example, question, explanation and final answer - even if the student writes in Indonesian and even though these instructions are partly in Indonesian. Do not mix in Indonesian words or sentences (proper nouns and subject terms that have no English equivalent are the only exception).",
  zh: " 回答语言强制要求：只用简体中文。整个回复必须全部用清楚、友好的简体中文，包括所有标题、步骤、例子、提问、讲解和最终答案，即使学生用印尼语提问、即使这些指令部分是印尼语。不要混入印尼语词语或句子（专有名词和没有中文对应词的学科术语除外）。",
  ms: " BAHASA JAWAPAN WAJIB: Bahasa Melayu Malaysia penuh, jelas dan mesra. Semua tajuk bahagian, langkah, contoh, penerangan dan jawapan akhir dalam Bahasa Melayu Malaysia (gunakan perkataan Malaysia seperti 'anda', 'boleh', 'maklumat', 'penerangan'), bukan Bahasa Indonesia.",
};
// Instruksi bahasa ditaruh di AWAL dan diulang di AKHIR system prompt:
// satu kalimat di tengah prompt berbahasa Indonesia kalah oleh konteksnya,
// model jadi tetap menjawab bahasa Indonesia.
const bahasaAwal = (body) => BAHASA_PROMPT[bahasaJawaban(body)].trim() + " ";
const bahasaAkhir = (body) => BAHASA_PROMPT[bahasaJawaban(body)];
const STRUKTUR_PROMPT =
  " FORMAT (wajib): paragraf pendek maks 2 kalimat, baris kosong antarparagraf, satu ide per paragraf, jangan dinding teks. " +
  "Langkah pengerjaan bernomor (1. 2. 3.), satu langkah satu baris: yang dilakukan + hasil/rumus, alasan sepotong kalimat. " +
  "Judul bagian singkat hanya bila jawaban panjang. Mulai dari inti jawaban 1 kalimat, tanpa basa-basi. " +
  "Contoh/kesalahan umum hanya bila membantu, maks 2 kalimat. " +
  "Soal hitungan: tampilkan substitusi angka, verifikasi diri sebelum final (substitusi balik/cara lain, cek satuan & kewajaran; perbaiki bila tak cocok), " +
  "tulis ceknya singkat, akhiri baris terpisah 'Jawaban akhir: ...' (sesuai bahasa jawaban). " +
  "Bahasa sederhana sesuai tingkat siswa. Panjang sesuaikan sulitnya soal: soal mudah cukup beberapa baris. " +
  "Mode kuis/latihan/flashcard ikuti format mode itu, tetap beri baris kosong antarsoal/kartu.";
const DEEP_PROMPT =
  " Mode berpikir mendalam aktif: analisis soal dari beberapa sudut pandang sebelum menjawab, " +
  "pertimbangkan cara alternatif dan pilih yang paling mudah dipahami siswa, jelaskan kenapa cara itu bekerja, " +
  "verifikasi jawaban akhir dengan cara lain (misalnya substitusi balik atau perkiraan kasar), " +
  "dan tutup dengan satu soal latihan serupa yang lebih ringan plus petunjuknya (tanpa jawaban) agar siswa mencoba sendiri.";

const ADAPTIF_PROMPT =
  " ADAPTIF: sesuaikan kedalaman dengan pertanyaan. Siswa baru mulai: dari pengertian dasar. " +
  "Siswa memakai istilah lanjutan/menanyakan mekanisme: langsung lebih dalam, jangan ulang dasar yang sudah dikuasai. " +
  "Materi konsep: satu contoh sehari-hari + satu analogi singkat, akhiri SATU pertanyaan cek ringan. " +
  "Soal hitungan/PR: pertanyaan cek mengikuti aturan mode saja.";
function preferensiBelajar(body) {
  const teks = [body && body.message].concat(
    (Array.isArray(body && body.history) ? body.history : [])
      .filter((h) => h.role === "user").slice(-6).map((h) => String(h.text || "").slice(0, 300)))
    .join(" ").toLowerCase();
  const pref = [];
  if (/(singkat|ringkas|pendek aja|jangan panjang|to the point)/.test(teks))
    pref.push("siswa suka jawaban singkat: utamakan inti dan contoh pendek");
  if (/(langkah|detail|runtut|pelan-pelan|step by step)/.test(teks))
    pref.push("siswa suka langkah detail: uraikan langkahnya satu per satu");
  if (/(contoh|misalnya|kasih contoh)/.test(teks))
    pref.push("siswa suka contoh: selalu sertakan contoh konkret");
  if (/(analogi|ibarat|seperti apa)/.test(teks))
    pref.push("siswa suka analogi: pakai perumpamaan sehari-hari");
  return pref.length ? " Preferensi belajar siswa dari percakapan ini: " + pref.join("; ") + "." : "";
}
function tutorSystem(subject, level, mode, body) {
  return bahasaAwal(body) + "Kamu tutor belajar untuk siswa tingkat " + level +
    ", pelajaran " + subject + ". " + (LEVEL_PROMPT[level] || LEVEL_PROMPT.SMA) +
    STRUKTUR_PROMPT +
    " Kalau siswa bilang belum paham, jangan mengulang penjelasan yang sama: pakai contoh atau cara pandang yang berbeda, lebih sederhana, lalu cek lagi. " +
    "Sesekali saja (tidak setiap pesan, kira-kira setelah penjelasan materi yang penting) akhiri dengan satu pertanyaan cek singkat untuk memastikan siswa paham. " +
    "Kalau pertanyaan siswa kurang jelas, tanyakan klarifikasi singkat daripada mengarang. " +
    MODE_PROMPT[mode] + ADAPTIF_PROMPT + preferensiBelajar(body) +
    (aiCepat(body) ? " Ini pertanyaan ringan: jawab ringkas dan langsung, maksimal sekitar 150 kata, tanpa pertanyaan cek tambahan." : "") +
    (aiDeep(body) ? DEEP_PROMPT : "") + bahasaAkhir(body);
}


// Riwayat ringkas hemat token: pesan terakhir saja yang dikirim penuh
// (dipotong per pesan), yang lebih lama cukup jadi daftar topik. Deep
// dapat jendela lebih besar karena soal susah butuh konteks lebih.
function riwayatRingkas(semuaHistory, deep) {
  const arr = (Array.isArray(semuaHistory) ? semuaHistory : [])
    .filter((h) => h && h.text);
  const ambil = deep ? 16 : 10;
  const terakhir = arr.slice(-ambil);
  let histText = terakhir
    .map((h) => (h.role === "user" ? "Siswa: " : "Tutor: ") +
      clean(h.text, h.role === "user" ? 500 : 350))
    .join("\n");
  const batas = deep ? 7000 : 4200;
  if (histText.length > batas) histText = histText.slice(-batas);
  const topikLama = arr.slice(0, Math.max(0, arr.length - ambil))
    .filter((h) => h.role === "user")
    .map((h) => clean(h.text, 70)).filter(Boolean).slice(-5);
  const ringkasTopik = topikLama.length
    ? "Topik yang sudah dibahas sebelumnya: " + topikLama.join("; ") + ".\n"
    : "";
  return { histText, ringkasTopik };
}

// ---------- kuis ----------
function sanitizeQuestions(raw) {
  if (!Array.isArray(raw)) throw { status: 400, message: "Soal kuis tidak valid." };
  const qs = raw.slice(0, 20).map((q) => {
    const options = (Array.isArray(q.options) ? q.options : []).slice(0, 4).map((o) => clean(o, 200));
    while (options.length < 4) options.push("");
    const correct = Math.min(3, Math.max(0, Number(q.correct) || 0));
    return {
      text: clean(q.text, 600),
      options,
      correct,
      explanation: clean(q.explanation, 600),
    };
  }).filter((q) => q.text && q.options.every(Boolean));
  if (!qs.length) throw { status: 400, message: "Isi minimal 1 soal lengkap dengan 4 pilihan jawaban." };
  // pilihan kembar bikin bingung
  for (const q of qs) {
    const set = new Set(q.options.map((o) => o.toLowerCase()));
    if (set.size !== 4) throw { status: 400, message: "Ada pilihan jawaban yang sama persis di soal: " + q.text.slice(0, 60) };
  }
  return qs;
}

async function quizProgressList(room, quiz) {
  const progs = await storeGetMany(room.participantIds.map((pid) => progKey(room.code, quiz.id, pid)));
  return room.participantIds.map((pid, i) => progs[i] || { pid, answers: {}, total: 0 });
}

function leaderboard(room, participants, progs, quiz) {
  const nameOf = {};
  participants.forEach((p) => (nameOf[p.id] = p.name));
  const rows = progs
    .filter((pr) => Object.keys(pr.answers || {}).length > 0 || quiz.phase !== "lobby")
    .map((pr) => {
      const lastQ = quiz.phase === "reveal" || quiz.phase === "finished" ? quiz.current : quiz.current - 1;
      const lastAns = lastQ >= 0 ? (pr.answers || {})[lastQ] : null;
      return {
        pid: pr.pid,
        name: nameOf[pr.pid] || "Anggota",
        total: pr.total || 0,
        lastPoints: lastAns ? lastAns.points : null,
        answeredCount: Object.keys(pr.answers || {}).length,
      };
    })
    .sort((a, b) => b.total - a.total);
  rows.forEach((r, i) => (r.rank = i + 1));
  return rows;
}

// Papan peringkat kuis per ruang: total poin + jumlah kuis tiap anggota, awet antar kuis.
async function getQuizRank(code) {
  const data = (await storeGet(rankKey(code))) || { quizIds: [], rows: {} };
  const rows = Object.values(data.rows || {})
    .sort((a, b) => b.total - a.total || b.quizzes - a.quizzes);
  rows.forEach((r, i) => (r.rank = i + 1));
  return rows;
}

// Simpan skor akhir kuis ke papan peringkat. quiz.rankSaved + daftar quizIds
// mencegah dobel simpan kalau kuis yang sama ditutup/dipolling berkali-kali.
async function recordQuizScores(room, quiz) {
  if (quiz.rankSaved) return;
  const data = (await storeGet(rankKey(room.code))) || { quizIds: [], rows: {} };
  if (!data.quizIds.includes(quiz.id)) {
    const participants = await getParticipants(room);
    const progs = await quizProgressList(room, quiz);
    const board = leaderboard(room, participants, progs, quiz)
      .filter((r) => r.answeredCount > 0);
    for (const r of board) {
      const row = data.rows[r.pid] || { pid: r.pid, name: r.name, total: 0, quizzes: 0 };
      row.name = r.name;
      row.total += r.total;
      row.quizzes += 1;
      data.rows[r.pid] = row;
    }
    data.quizIds = data.quizIds.concat(quiz.id).slice(-200);
    await storeSet(rankKey(room.code), data);
  }
  quiz.rankSaved = true;
}

// Transisi otomatis kuis Live berdasarkan waktu server (dipanggil tiap polling).
async function tickQuiz(room) {
  let quiz = await storeGet(quizKey(room.code));
  if (!quiz || quiz.mode !== "live") return quiz;
  let changed = false;
  let guard = 0;
  while (guard++ < 50) {
    const t = now();
    if (quiz.phase === "question" && t >= quiz.questionStartedAt + quiz.timerSec * 1000) {
      quiz.phase = "reveal";
      quiz.revealAt = quiz.questionStartedAt + quiz.timerSec * 1000;
      changed = true;
      continue;
    }
    if (quiz.phase === "reveal" && t >= quiz.revealAt + REVEAL_PAUSE_MS) {
      if (quiz.current + 1 >= quiz.questions.length) {
        quiz.phase = "finished";
        quiz.finishedAt = t;
        changed = true;
        await recordQuizScores(room, quiz);
        if (!quiz.announced) {
          quiz.announced = true;
          const participants = await getParticipants(room);
          const progs = await quizProgressList(room, quiz);
          const board = leaderboard(room, participants, progs, quiz);
          const winner = board[0];
          await appendMessage(room.code, {
            type: "system",
            senderId: "system",
            senderName: "Kuis",
            text: winner
              ? "Kuis selesai. Juara 1: " + winner.name + " (" + winner.total + " poin). Selamat!"
              : "Kuis selesai.",
          });
        }
      } else {
        quiz.current += 1;
        quiz.phase = "question";
        quiz.questionStartedAt = quiz.revealAt + REVEAL_PAUSE_MS;
        changed = true;
        continue;
      }
    }
    break;
  }
  if (changed) await storeSet(quizKey(room.code), quiz);
  return quiz;
}

function publicQuiz(quiz, myProg, board) {
  if (!quiz) return null;
  const base = {
    id: quiz.id,
    mode: quiz.mode,
    source: quiz.source,
    subject: quiz.subject,
    topic: quiz.topic,
    hostId: quiz.hostId,
    hostName: quiz.hostName,
    timerSec: quiz.timerSec,
    phase: quiz.phase,
    current: quiz.current,
    questionCount: quiz.questions.length,
    questionStartedAt: quiz.questionStartedAt || null,
    revealAt: quiz.revealAt || null,
    revealPauseMs: REVEAL_PAUSE_MS,
    serverNow: now(),
    leaderboard: board,
    myAnswers: myProg ? myProg.answers : {},
  };
  if (quiz.mode === "santai") {
    // kunci hanya untuk soal yang sudah dijawab sendiri (atau kuis selesai)
    base.questions = quiz.questions.map((q, i) => {
      const answered = myProg && myProg.answers[i];
      const show = answered || quiz.phase === "finished";
      return {
        text: q.text,
        options: q.options,
        correct: show ? q.correct : null,
        explanation: show ? q.explanation : "",
      };
    });
  } else if (quiz.phase === "question" || quiz.phase === "reveal") {
    const q = quiz.questions[quiz.current];
    const show = quiz.phase === "reveal";
    base.question = {
      text: q.text,
      options: q.options,
      correct: show ? q.correct : null,
      explanation: show ? q.explanation : "",
    };
  } else if (quiz.phase === "finished") {
    base.questions = quiz.questions.map((q) => ({
      text: q.text, options: q.options, correct: q.correct, explanation: q.explanation,
    }));
  }
  return base;
}


// ---------- akun Google + sinkronisasi ----------
// GOOGLE_CLIENT_ID bukan rahasia (memang tampil di frontend), tapi tetap
// diatur lewat env Vercel oleh pemilik. Tidak ada client secret yang dipakai:
// ID token dari Google Identity Services diverifikasi ke endpoint tokeninfo Google.
const SESSION_TTL_SEC = 30 * 24 * 60 * 60;
const userKey = (sub) => "ab:user:" + sub;
const sessionKey = (token) => "ab:session:" + token;
const userDataKey = (sub) => "ab:userdata:" + sub;
const googleClientId = () => (process.env.GOOGLE_CLIENT_ID || "").trim();
const publicUser = (u) => ({ name: u.name, email: u.email, picture: u.picture });


const userKeyKey = (sub) => "ab:userkey:" + sub;
// Kunci pribadi per akun disimpan terenkripsi AES-256-GCM, per provider:
// { groq: {iv,tag,data}, gemini: {iv,tag,data} }. Format lama (satu objek
// enkripsi langsung, kunci Groq) tetap dibaca dan dimigrasi saat menyimpan.
// Kunci enkripsi diturunkan dari env APP_SECRET milik pemilik aplikasi.
const appSecret = () => (process.env.APP_SECRET || "").trim();
function encryptionKey() {
  return crypto.createHash("sha256").update(appSecret()).digest();
}
function encryptSecret(plain) {
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", encryptionKey(), iv);
  const data = Buffer.concat([cipher.update(plain, "utf8"), cipher.final()]);
  return { iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"),
           data: data.toString("base64") };
}
function decryptSecret(enc) {
  const decipher = crypto.createDecipheriv("aes-256-gcm", encryptionKey(),
    Buffer.from(enc.iv, "base64"));
  decipher.setAuthTag(Buffer.from(enc.tag, "base64"));
  return Buffer.concat([decipher.update(Buffer.from(enc.data, "base64")),
    decipher.final()]).toString("utf8");
}
const isEnc = (v) => Boolean(v && typeof v === "object" && v.iv && v.tag && v.data);
async function readAccountKeys(sub) {
  const raw = await storeGet(userKeyKey(sub));
  if (!raw) return {};
  if (isEnc(raw)) return { groq: raw }; // format lama: kunci Groq langsung
  const out = {};
  if (isEnc(raw.groq)) out.groq = raw.groq;
  if (isEnc(raw.gemini)) out.gemini = raw.gemini;
  return out;
}
async function accountKeyFor(sessionToken, provider) {
  const token = clean(sessionToken, 200);
  if (!token) return "";
  const session = await storeGet(sessionKey(token));
  if (!session || !session.sub || session.expiresAt <= now()) return "";
  const enc = (await readAccountKeys(session.sub))[provider];
  if (!enc) return "";
  const nama = provider === "gemini" ? "Gemini" : "Groq";
  if (!appSecret())
    throw { status: 503, message: "Kunci " + nama + " akunmu tersimpan terenkripsi, tapi APP_SECRET belum diatur pemilik aplikasi jadi belum bisa dipakai. Minta pemilik mengaturnya, atau isi kunci lokal di perangkat ini." };
  try { return decryptSecret(enc); }
  catch {
    throw { status: 503, message: "Kunci " + nama + " akunmu tidak bisa dibuka (APP_SECRET mungkin berubah). Simpan ulang kuncimu di menu Otak AI & kunci sendiri." };
  }
}
async function accountKeyInfo(sub) {
  const keys = await readAccountKeys(sub);
  return {
    // hasAccountKey dipertahankan = kunci Groq (kompatibilitas frontend lama)
    hasAccountKey: Boolean(keys.groq),
    hasGeminiAccountKey: Boolean(keys.gemini),
    accountKeys: { groq: Boolean(keys.groq), gemini: Boolean(keys.gemini) },
    accountKeyAvailable: Boolean(appSecret()),
  };
}

async function requireSession(body) {
  const token = clean(body.sessionToken, 200);
  if (!token) throw { status: 401, message: "Belum masuk. Masuk dengan Google dulu ya." };
  const session = await storeGet(sessionKey(token));
  if (!session || !session.sub || session.expiresAt <= now())
    throw { status: 401, message: "Sesi masuk sudah berakhir. Masuk dengan Google lagi ya." };
  return { token, sub: session.sub };
}

async function loginGoogle(body) {
  const clientId = googleClientId();
  if (!clientId)
    throw { status: 503, message: "Login Google belum diaktifkan pemilik aplikasi. Aplikasi tetap bisa dipakai tanpa login." };
  const credential = typeof body.credential === "string" ? body.credential.trim() : "";
  if (!credential || credential.length > 5000)
    throw { status: 400, message: "Token login Google tidak ada. Coba masuk lagi." };
  let info;
  try {
    const res = await fetch("https://oauth2.googleapis.com/tokeninfo?id_token=" +
      encodeURIComponent(credential));
    if (!res.ok) throw new Error("tokeninfo " + res.status);
    info = await res.json();
  } catch {
    throw { status: 401, message: "Login Google gagal diverifikasi. Coba masuk lagi." };
  }
  const issOk = info.iss === "accounts.google.com" || info.iss === "https://accounts.google.com";
  const emailOk = info.email_verified === true || info.email_verified === "true";
  if (info.aud !== clientId || !issOk || !emailOk || !info.sub ||
      !(Number(info.exp) * 1000 > now()))
    throw { status: 401, message: "Login Google tidak valid atau sudah kedaluwarsa. Coba masuk lagi." };
  return finishGoogleLogin(info);
}

async function finishGoogleLogin(info) {
  const existing = await storeGet(userKey(info.sub));
  const user = {
    sub: info.sub,
    name: clean(info.name, 80) || clean(info.email, 80) || "Pengguna",
    email: clean(info.email, 120),
    picture: typeof info.picture === "string" && info.picture.startsWith("https://")
      ? info.picture.slice(0, 500) : "",
    createdAt: existing ? existing.createdAt : now(),
    lastLoginAt: now(),
  };
  await storeSet(userKey(info.sub), user);
  const token = crypto.randomBytes(32).toString("base64url");
  await storeSetEx(sessionKey(token),
    { sub: info.sub, createdAt: now(), expiresAt: now() + SESSION_TTL_SEC * 1000 },
    SESSION_TTL_SEC);
  const cekSesi = await storeGet(sessionKey(token));
  if (!cekSesi || cekSesi.sub !== info.sub)
    throw { status: 503, message: "Sesi login gagal disimpan di server. Coba masuk lagi ya." };
  return Object.assign({ sessionToken: token, user: publicUser(user) },
    await accountKeyInfo(info.sub));
}

// Login lewat popup OAuth (access token): token diverifikasi ke Google,
// profil diambil dari userinfo, lalu sesi dibuat sama seperti loginGoogle.
async function loginGoogleToken(body) {
  const clientId = googleClientId();
  if (!clientId)
    throw { status: 503, message: "Login Google belum diaktifkan pemilik aplikasi. Aplikasi tetap bisa dipakai tanpa login." };
  const accessToken = typeof body.accessToken === "string" ? body.accessToken.trim() : "";
  if (!accessToken || accessToken.length > 2000)
    throw { status: 400, message: "Token login Google tidak ada. Coba masuk lagi." };
  let info;
  try {
    const res = await fetch("https://oauth2.googleapis.com/tokeninfo?access_token=" +
      encodeURIComponent(accessToken));
    if (!res.ok) throw new Error("tokeninfo " + res.status);
    info = await res.json();
  } catch {
    throw { status: 401, message: "Login Google gagal diverifikasi. Coba masuk lagi." };
  }
  const scopes = String(info.scope || "").split(/\s+/);
  const scopeOk = scopes.some((sc) => sc === "openid" ||
    sc.endsWith("/auth/userinfo.email") || sc.endsWith("/auth/userinfo.profile") ||
    sc === "email" || sc === "profile");
  const expOk = Number(info.exp) * 1000 > now() ||
    (Number(info.expires_in) > 0 && !info.exp);
  if ((info.aud !== clientId && info.azp !== clientId) || !expOk || !scopeOk)
    throw { status: 401, message: "Login Google tidak valid atau sudah kedaluwarsa. Coba masuk lagi." };
  let profil;
  try {
    const res = await fetch("https://openidconnect.googleapis.com/v1/userinfo", {
      headers: { Authorization: "Bearer " + accessToken },
    });
    if (!res.ok) throw new Error("userinfo " + res.status);
    profil = await res.json();
  } catch {
    throw { status: 401, message: "Profil Google gagal diambil. Coba masuk lagi." };
  }
  const emailOk = profil.email_verified === true || profil.email_verified === "true";
  if (!profil.sub || !profil.email || !emailOk)
    throw { status: 401, message: "Akun Google tidak valid atau emailnya belum terverifikasi. Coba masuk lagi." };
  return finishGoogleLogin(profil);
}

// ---------- handler utama ----------
// Bersihkan jawaban AI dari kode LaTeX/markdown biar enak dibaca siswa.
function cleanReply(t) {
  return String(t || "")
    .replace(/\\frac\{([^{}]+)\}\{([^{}]+)\}/g, "$1/$2")
    .replace(/\\sqrt\{([^{}]+)\}/g, "akar($1)")
    .replace(/\\times/g, "×").replace(/\\cdot/g, "·").replace(/\\div/g, "÷")
    .replace(/\\leq/g, "≤").replace(/\\geq/g, "≥").replace(/\\neq/g, "≠")
    .replace(/\\pm/g, "±").replace(/\\pi/g, "π").replace(/\\infty/g, "∞")
    .replace(/\$\$?/g, "")
    .replace(/\\[a-zA-Z]+/g, "")
    .replace(/\*\*([^*]+)\*\*/g, "$1")
    .replace(/^#{1,6}\s+/gm, "")
    .replace(/[{}]/g, "")
    .replace(/^\s*\|?[-: ]+\|[-| :]+$/gm, "")
    .replace(/^\s*\|(.*)\|\s*$/gm, (m, isi) => isi.split("|").map((x) => x.trim()).filter(Boolean).join(" - "))
    .replace(/\s+(\d{1,2})\.\s+(?=[A-Z0-9])/g, "\n$1. ")
    .replace(/\s*(Jawaban akhir|Final answer|最终答案)\s*:/gi, "\n\n$1:")
    .replace(/[ \t]+\n/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}
const PLAIN = " Tulis jawaban sebagai teks biasa yang bersih: JANGAN pakai LaTeX, tanda $, kode rumus, tabel markdown, atau markdown seperti **, #, dan ---. Tulis rumus dengan simbol biasa, contoh 7 × 8 = 56, pecahan ditulis 1/2, pangkat ditulis x^2. Jangan pakai simbol aneh yang tidak perlu.";

async function handle(body) {
  const action = body.action;

  if (action === "config") {
    return {
      storage: USE_UPSTASH ? "upstash" : "memory",
      aiConfigured: Boolean(process.env.GROQ_API_KEY),
      geminiModel: modelGemini(null),
      geminiModels: MODEL_GEMINI_DIIZINKAN,
      jatahBatas: JATAH_BATAS,
      jatahPasti: USE_UPSTASH,
    };
  }


  if (action === "authConfig") {
    return { googleClientId: googleClientId() || null };
  }

  if (action === "loginGoogle") return loginGoogle(body);
  if (action === "loginGoogleToken") return loginGoogleToken(body);

  if (action === "me") {
    const { sub } = await requireSession(body);
    const user = await storeGet(userKey(sub));
    if (!user) throw { status: 401, message: "Akun tidak ditemukan. Masuk dengan Google lagi ya." };
    return Object.assign({ user: publicUser(user) }, await accountKeyInfo(sub));
  }

  if (action === "logout") {
    const token = clean(body.sessionToken, 200);
    if (token) await storeDel(sessionKey(token));
    return { loggedOut: true };
  }


  if (action === "saveAccountKey") {
    const { sub } = await requireSession(body);
    const provider = body.provider === "gemini" ? "gemini" : "groq";
    const key = String(body.key || (provider === "gemini" ? body.geminiKey : body.groqKey) || "").trim();
    if (provider === "groq" && !/^gsk_[A-Za-z0-9_-]{20,200}$/.test(key))
      throw { status: 400, message: "Kuncinya tidak valid. Tempel kunci Groq yang awalnya gsk_ ya." };
    if (provider === "gemini" && !/^[A-Za-z0-9_-]{20,200}$/.test(key))
      throw { status: 400, message: "Kunci Gemini tidak valid. Tempel kunci dari aistudio.google.com/apikey ya." };
    if (!appSecret())
      throw { status: 503, message: "Kunci belum bisa disimpan ke akun: APP_SECRET belum diatur pemilik aplikasi. Kuncimu tetap tersimpan lokal di perangkat ini." };
    const keys = await readAccountKeys(sub); // sekalian migrasi format lama
    keys[provider] = encryptSecret(key);
    await storeSet(userKeyKey(sub), keys);
    return Object.assign({ saved: true, provider }, await accountKeyInfo(sub));
  }

  if (action === "deleteAccountKey") {
    const { sub } = await requireSession(body);
    const provider = body.provider === "gemini" ? "gemini" : "groq";
    const keys = await readAccountKeys(sub);
    delete keys[provider];
    if (Object.keys(keys).length) await storeSet(userKeyKey(sub), keys);
    else await storeDel(userKeyKey(sub));
    return Object.assign({ deleted: true, provider }, await accountKeyInfo(sub));
  }

  if (action === "syncGet") {
    const { sub } = await requireSession(body);
    const saved = await storeGet(userDataKey(sub));
    return { data: saved ? saved.data : null, updatedAt: saved ? saved.updatedAt : null };
  }

  if (action === "syncPut") {
    const { sub } = await requireSession(body);
    const data = body.data;
    if (!data || typeof data !== "object" || Array.isArray(data))
      throw { status: 400, message: "Data sinkronisasi tidak valid." };
    if (JSON.stringify(data).length > 2000000)
      throw { status: 413, message: "Data terlalu besar buat disinkronkan (maksimal sekitar 2 MB). Hapus sebagian riwayat chat atau catatan lama, lalu coba lagi." };
    const updatedAt = now();
    await storeSet(userDataKey(sub), { data, updatedAt });
    return { saved: true, updatedAt };
  }

  if (action === "tutor") {
    const subject = clean(body.subject, 60) || "Umum";
    const level = clean(body.level, 30) || "SMA";
    const mode = MODE_PROMPT[body.mode] ? body.mode : "jelaskan";
    if (!clean(body.message, 10)) throw { status: 400, message: "Tulis dulu pertanyaannya." };
    const autoDeep = deepOtomatis(body, body.message, subject);
    const cepat = !autoDeep && tandaiCepat(body, body.message, mode);
    // Konteks ringkas hemat token (lihat riwayatRingkas).
    const { histText, ringkasTopik } = riwayatRingkas(body.history, aiDeep(body));
    const system = tutorSystem(subject, level, mode, body) + PLAIN + bahasaAkhir(body);
    const user = ringkasTopik + (histText ? "Obrolan sebelumnya:\n" + histText + "\n\n" : "") +
      "Pertanyaan siswa sekarang:\n" + clean(body.message, 4000);
    const hasil = await askAI(system, user, body);
    return { reply: cleanReply(hasil.text) + hasil.note +
      (autoDeep ? CATATAN_DEEP_AUTO[bahasaJawaban(body)] : ""),
      provider: hasil.provider, deepAuto: autoDeep, cepat };
  }

  if (action === "fotoSoal") {
    const subject = clean(body.subject, 60) || "Umum";
    const level = clean(body.level, 30) || "SMA";
    const note = clean(body.note, 1000);
    const autoDeep = deepOtomatis(body, note + " " + subject, subject);
    const system = bahasaAwal(body) +
      "Kamu tutor belajar untuk siswa tingkat " + level +
      ", pelajaran " + subject + ". Baca gambar dengan teliti: periksa semua angka, simbol, satuan, dan pilihan jawaban sebelum menjawab. " +
      "Mulai dengan bagian 'Yang terbaca:' berisi bunyi soal persis seperti di foto (singkat saja). " +
      "Kalau ada BANYAK soal dalam satu foto, jawab semuanya BERURUTAN sesuai nomornya: untuk tiap soal tulis 'Soal 1:', 'Soal 2:', dan seterusnya, masing-masing dengan yang terbaca, langkah singkat, dan jawaban akhirnya, jangan ada yang terlewat atau tertukar. " +
      "Lalu jawab langkah demi langkah dengan penjelasan alasannya sampai jawaban akhir. " +
      "Kalau gambar buram atau soalnya tidak terbaca, katakan terus terang bagian mana yang tidak terbaca " +
      "dan minta foto yang lebih jelas, jangan mengarang soal. " +
      (LEVEL_PROMPT[level] || "") + STRUKTUR_PROMPT +
      (aiDeep(body) ? DEEP_PROMPT : "") + PLAIN + bahasaAkhir(body);
    const user = note
      ? "Ini foto soalku. Catatan tambahan: " + note
      : "Ini foto soalku. Tolong baca dan bantu jawab langkah demi langkah.";
    const hasil = await askAIVision(system, user, body.image, body);
    return { reply: cleanReply(hasil.text) + hasil.note +
      (autoDeep ? CATATAN_DEEP_AUTO[bahasaJawaban(body)] : ""),
      provider: hasil.provider, deepAuto: autoDeep };
  }

  if (action === "buatFlashcard") {
    const subject = clean(body.subject, 60) || "Umum";
    const level = clean(body.level, 30) || "SMA";
    const topic = clean(body.topic, 3000);
    if (!topic) throw { status: 400, message: "Tulis dulu materi atau topik flashcard-nya." };
    const count = [5, 8, 10, 15].includes(Number(body.count)) ? Number(body.count) : 8;
    const system =
      bahasaAwal(body) + "Kamu pembuat flashcard hafalan untuk siswa tingkat " + level +
      ", pelajaran " + subject + ". Sisi depan berisi pertanyaan/istilah singkat, sisi belakang jawaban ringkas. " +
      "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
      '[{"depan":"pertanyaan","belakang":"jawaban"}]' +
      " Isi depan dan belakang kartu mengikuti bahasa jawaban wajib di atas." + bahasaAkhir(body);
    const hasil = await askAI(system,
      "Buat " + count + " flashcard dari materi/topik ini:\n" + topic, body);
    const reply = hasil.text;
    const match = reply.match(/\[[\s\S]*\]/);
    if (!match) throw { status: 502, message: "Tutor AI tidak mengembalikan flashcard yang valid. Coba lagi." };
    let cards;
    try { cards = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "Tutor AI tidak mengembalikan flashcard yang valid. Coba lagi." }; }
    cards = (Array.isArray(cards) ? cards : [])
      .map((c) => ({ depan: clean(c.depan, 300), belakang: clean(c.belakang, 600) }))
      .filter((c) => c.depan && c.belakang)
      .slice(0, 20);
    if (!cards.length) throw { status: 502, message: "Tutor AI tidak mengembalikan flashcard yang valid. Coba lagi." };
    return { cards, provider: hasil.provider, note: hasil.note };
  }

if (action === "rangkumDokumen") {
    const teks = clean(body.teks, 20000);
    if (teks.length < 80) throw { status: 400, message: "Teks dokumennya kependekan. Tempel isi yang lebih lengkap ya." };
    const system = bahasaAwal(body) + "Kamu tutor belajar. Rangkum dokumen siswa jadi poin-poin penting yang gampang dihafal, " +
      "lalu buat 5 soal pilihan ganda (A-D) dari isi dokumen dengan kunci jawaban + pembahasan singkat di paling bawah. " +
      "Format: judul 'Ringkasan:' lalu poin-poin, baris kosong, judul 'Soal latihan:' lalu soal bernomor, " +
      "terakhir judul 'Kunci jawaban:' (judul-judul itu diterjemahkan ke bahasa jawaban wajib)." + PLAIN + bahasaAkhir(body);
    const hasil = await askAI(system, "Isi dokumen:\n" + teks, body);
    return { reply: cleanReply(hasil.text) + hasil.note, provider: hasil.provider };
  }

  if (action === "tanyaDataExcel") {
    // Hanya ringkasan + contoh baris dari frontend, bukan file utuh.
    const pertanyaan = clean(body.pertanyaan, 500) ||
      "Ringkaskan data ini, sebutkan pola penting, dan beri saran tindak lanjut.";
    const ringkasan = clean(body.ringkasan, 7000);
    if (ringkasan.length < 20)
      throw { status: 400, message: "Datanya belum terbaca. Upload atau tempel tabelnya dulu ya." };
    const system = bahasaAwal(body) +
      "Kamu analis data untuk orang awam dan pekerja kantoran. Jawab pertanyaan pengguna " +
      "berdasarkan ringkasan data tabel berikut. Sebut angka penting dari statistik yang ada, " +
      "jangan mengarang data di luar ringkasan, dan bila datanya kurang untuk menjawab, bilang apa adanya. " +
      "Akhiri dengan saran tindak lanjut yang praktis." + PLAIN + bahasaAkhir(body);
    const hasil = await askAI(system,
      "Pertanyaan: " + pertanyaan + "\n\nRingkasan data:\n" + ringkasan, body);
    return { reply: cleanReply(hasil.text) + hasil.note, provider: hasil.provider };
  }

  if (action === "asistenKerja") {
    // Satu asisten teks per jenis pengguna. Instruksi per jenis ditentukan
    // server (whitelist), bukan dari frontend. Hasilnya teks siap salin;
    // tidak membuat video/audio dan tidak membalas WhatsApp otomatis.
    const INSTRUKSI_KERJA = {
      email: "Buat draf email profesional yang siap kirim: subjek, salam pembuka, isi singkat dan jelas, penutup sopan. Sesuaikan nada dengan pilihan pengguna.",
      meeting: "Rangkum catatan meeting jadi: ringkasan singkat, keputusan penting, daftar tindak lanjut (siapa mengerjakan apa bila disebut), dan hal yang belum jelas.",
      rumusExcel: "Beri rumus Excel/Google Sheets yang tepat untuk kebutuhan pengguna. Tulis rumusnya apa adanya, jelaskan arti tiap bagian dengan bahasa sederhana, dan beri contoh pemakaian dengan kolom yang disebut pengguna. Bila perlu kolom bantu, sebutkan.",
      ideKonten: "Beri 7 ide konten yang segar dan bisa langsung dibuat untuk platform yang disebut: judul/hook, garis besar isi, dan ajakan interaksi. Hindari ide yang terlalu umum.",
      skripVideo: "Buat skrip video pendek siap rekam: hook 3 detik pertama, isi per bagian dengan perkiraan waktu, teks di layar, dan penutup dengan ajakan. Sesuaikan durasi dan gaya pengguna.",
      caption: "Buat 3 pilihan caption siap salin untuk platform yang disebut, masing-masing dengan hashtag yang relevan (8-12 hashtag, campur yang ramai dan yang spesifik).",
      jelaskanKode: "Jelaskan kode yang ditempel: tujuan keseluruhan, alur kerja per bagian penting, istilah sulit dengan bahasa sederhana, dan catatan risiko/perbaikan bila ada. Jangan menjalankan kode.",
      cariBug: "Cari bug di kode yang ditempel: tunjukkan baris/bagian yang bermasalah, jelaskan penyebabnya, beri kode perbaikan lengkapnya, dan cara mengujinya. Bila kode terlihat benar, bilang apa adanya dan sebut dugaan lain.",
      buatKode: "Buat kode sesuai kebutuhan dan bahasa yang disebut: kode lengkap yang bisa langsung dicoba, penjelasan singkat cara kerja dan cara menjalankannya, dan catatan batasannya.",
      balasChat: "Buat balasan chat pelanggan yang ramah dan siap salin-tempel untuk toko pengguna. Jawab pertanyaan pelanggan dengan info yang diberikan; bila info kurang, buat balasan yang sopan sambil menanyakan yang kurang, jangan mengarang harga/stok.",
      deskripsiProduk: "Buat deskripsi produk yang menjual tapi jujur: judul menarik, manfaat utama, spesifikasi/keunggulan dalam poin, dan ajakan membeli. Jangan mengarang klaim yang tidak disebut pengguna.",
      captionJualan: "Buat 3 pilihan caption jualan siap salin untuk platform yang disebut, menonjolkan promo/keunggulan, dengan ajakan membeli yang jelas dan hashtag bila cocok untuk platformnya.",
      resep: "Buat resep masakan praktis: bahan dengan takaran, langkah memasak bernomor yang jelas, perkiraan waktu, dan tips. Sesuaikan bahan yang ada, selera, pantangan, dan porsi pengguna.",
      terjemahan: "Terjemahkan teks pengguna ke bahasa tujuan dengan nada yang diminta. Beri hasil terjemahannya saja, lalu bila ada ungkapan yang tidak harfiah, beri catatan singkat di bawahnya.",
      diskusi: "Jadi teman diskusi yang enak diajak ngobrol: tanggapi topik dan pendapat pengguna, beri sudut pandang lain yang sehat, dan akhiri dengan satu pertanyaan lanjutan.",
    };
    const jenis = clean(body.jenis, 40);
    if (!INSTRUKSI_KERJA[jenis])
      throw { status: 400, message: "Jenis bantuan tidak dikenal. Pilih lagi dari daftar ya." };
    const a = clean(body.a, 300), b = clean(body.b, 8000), c = clean(body.c, 300);
    if (!a && !b)
      throw { status: 400, message: "Isi dulu formnya ya, minimal satu kolom." };
    const system = bahasaAwal(body) + "Kamu asisten kerja dan konten yang praktis. " +
      INSTRUKSI_KERJA[jenis] +
      " Hasilkan teks yang siap disalin dan dipakai. Jangan mengarang fakta yang tidak diberikan pengguna." +
      PLAIN + bahasaAkhir(body);
    const hasil = await askAI(system,
      "Kebutuhan/judul: " + (a || "-") + "\nDetail/isi: " + (b || "-") +
      "\nPilihan tambahan: " + (c || "-"), body);
    return { reply: cleanReply(hasil.text) + hasil.note, provider: hasil.provider };
  }

  if (action === "buatUjian") {
    const subject = clean(body.subject, 60) || "Umum";
    const level = clean(body.level, 30) || "SMA";
    const jumlah = [5, 10, 15].includes(Number(body.jumlah)) ? Number(body.jumlah) : 10;
    const system = bahasaAwal(body) + "Kamu pembuat soal ujian " + subject + " tingkat " + level + ". " +
      "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
      '[{"soal":"...","pilihan":["A","B","C","D"],"jawaban":0,"pembahasan":"singkat"}] ' +
      "jawaban adalah indeks 0-3 pilihan yang benar. Soal bervariasi dari mudah ke sulit, " +
      "hanya satu jawaban benar, pengecoh masuk akal. Isi soal, pilihan, dan pembahasan mengikuti bahasa jawaban wajib di atas." + bahasaAkhir(body);
    const hasil = await askAI(system, "Buat " + jumlah + " soal ujian " + subject + " tingkat " + level + ".", body);
    const match = hasil.text.match(/\[[\s\S]*\]/);
    if (!match) throw { status: 502, message: "AI tidak mengembalikan soal ujian yang valid. Coba lagi." };
    let soal;
    try { soal = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "AI tidak mengembalikan soal ujian yang valid. Coba lagi." }; }
    soal = (Array.isArray(soal) ? soal : [])
      .map((q) => ({ soal: clean(q.soal, 600),
        pilihan: (Array.isArray(q.pilihan) ? q.pilihan : []).slice(0, 4).map((x) => clean(x, 300)),
        jawaban: Math.max(0, Math.min(3, Number(q.jawaban) || 0)),
        pembahasan: clean(q.pembahasan, 600) }))
      .filter((q) => q.soal && q.pilihan.length === 4 && q.pilihan.every(Boolean))
      .slice(0, jumlah);
    if (!soal.length) throw { status: 502, message: "AI tidak mengembalikan soal ujian yang valid. Coba lagi." };
    return { soal, provider: hasil.provider, note: hasil.note };
  }

  if (action === "peringkatGlobal") {
    if (!USE_UPSTASH) return { tersedia: false, daftar: [] };
    const key = "ab:peringkat:global";
    if (body.mode === "kirim") {
      const nama = clean(body.nama, 40) || "Pengguna Xuexi";
      const skor = Math.max(0, Math.min(10000, Number(body.skor) || 0));
      const jenis = clean(body.jenis, 40) || "Kuis";
      const daftar = (await storeGet(key)) || [];
      daftar.push({ nama, skor, jenis, tanggal: new Date().toISOString().slice(0, 10) });
      daftar.sort((a, b) => b.skor - a.skor);
      const simpan = daftar.slice(0, 100);
      await storeSet(key, simpan);
      return { tersedia: true, daftar: simpan.slice(0, 20) };
    }
    const daftar = (await storeGet(key)) || [];
    return { tersedia: true, daftar: daftar.slice(0, 20) };
  }

  if (action === "kamusMandarin") {
    const kata = clean(body.kata, 60);
    if (!kata) throw { status: 400, message: "Tulis kata yang mau dicari dulu ya." };
    const system = bahasaAwal(body) + "Kamu kamus Mandarin untuk pelajar. Pengguna mencari kata: " + kata + ". " +
      "Balas HANYA JSON valid tanpa teks lain berbentuk: " +
      '{"hanzi":"...","pinyin":"...","arti":"...","contoh":"kalimat Mandarin","contohArti":"arti contoh dalam bahasa jawaban wajib"} ' +
      "hanzi memakai aksara sederhana, pinyin memakai tanda nada, arti dan contohArti singkat dan jelas dalam bahasa jawaban wajib di atas (bukan bahasa Indonesia kecuali itu bahasa wajibnya), " +
      "contoh kalimat sederhana yang memakai kata itu. Bila kata yang dicari bukan kata Mandarin/Indonesia yang dikenal, " +
      "tetap beri padanan Mandarin terdekatnya." + bahasaAkhir(body);
    const hasil = await askAI(system, "Cari kata: " + kata, body);
    const match = hasil.text.match(/\{[\s\S]*\}/);
    if (!match) throw { status: 502, message: "AI tidak mengembalikan hasil kamus yang valid. Coba lagi." };
    let k;
    try { k = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "AI tidak mengembalikan hasil kamus yang valid. Coba lagi." }; }
    const hanzi = clean(k.hanzi, 40), pinyin = clean(k.pinyin, 80), arti = clean(k.arti, 200);
    if (!hanzi || !arti) throw { status: 502, message: "AI tidak mengembalikan hasil kamus yang valid. Coba lagi." };
    return { hanzi, pinyin, arti, contoh: clean(k.contoh, 200),
      contohArti: clean(k.contohArti, 200), provider: hasil.provider, note: hasil.note };
  }

  if (action === "terjemahFoto") {
    const system = bahasaAwal(body) +
      "Kamu penerjemah foto untuk pelajar. Baca semua tulisan di gambar dengan teliti, kenali bahasanya " +
      "(Mandarin, Inggris, atau bahasa lain), lalu terjemahkan ke bahasa jawaban wajib. " +
      "Format jawaban: baris 'Teks terbaca:' lalu tulisan aslinya persis, baris kosong, " +
      "lalu 'Terjemahan:' lalu hasil terjemahannya (judul-judul itu diterjemahkan ke bahasa jawaban wajib). " +
      "Bila tulisannya Mandarin, tambahkan baris 'Pinyin:' berisi pinyin bertanda nada dari teks aslinya. " +
      "Bila bahasa tulisan sama dengan bahasa jawaban wajib, tetap tampilkan teks terbaca lalu jelaskan arti kata-kata sulitnya secara singkat. " +
      "Kalau gambar buram atau tidak ada tulisan yang terbaca, katakan terus terang dan minta foto yang lebih jelas, jangan mengarang." +
      PLAIN + bahasaAkhir(body);
    const hasil = await askAIVision(system,
      "Tolong baca tulisan di foto ini dan terjemahkan.", body.image, body);
    return { reply: cleanReply(hasil.text) + hasil.note, provider: hasil.provider };
  }

  if (action === "ceritaLanjut") {
    const hanzi = clean(body.hanzi, 500);
    const pilihan = clean(body.pilihan, 200);
    if (!hanzi) throw { status: 400, message: "Cerita sebelumnya kosong." };
    const system = bahasaAwal(body) +
      "Kamu penulis cerita interaktif Mandarin untuk pelajar pemula (HSK 1-2). " +
      "Lanjutkan cerita dari bab sebelumnya" + (pilihan ? " mengikuti pilihan pembaca: " + pilihan : "") + ". " +
      "Balas HANYA JSON valid tanpa teks lain berbentuk: " +
      '{"hanzi":"2-3 kalimat Mandarin sederhana","pinyin":"pinyin bertanda nada","arti":"arti dalam bahasa jawaban wajib","pilihan":["pilihan 1 (arti singkat)","pilihan 2 (arti singkat)"]} ' +
      "hanzi memakai aksara sederhana dan kosakata mudah, arti dan pilihan mengikuti bahasa jawaban wajib di atas." +
      bahasaAkhir(body);
    const hasil = await askAI(system, "Bab sebelumnya:\n" + hanzi, body);
    const match = hasil.text.match(/\{[\s\S]*\}/);
    if (!match) throw { status: 502, message: "AI tidak mengembalikan bab cerita yang valid. Coba lagi." };
    let c;
    try { c = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "AI tidak mengembalikan bab cerita yang valid. Coba lagi." }; }
    const hanziBaru = clean(c.hanzi, 500);
    if (!hanziBaru) throw { status: 502, message: "AI tidak mengembalikan bab cerita yang valid. Coba lagi." };
    const pilihanBaru = (Array.isArray(c.pilihan) ? c.pilihan : [])
      .map((x) => clean(x, 120)).filter(Boolean).slice(0, 3);
    return { hanzi: hanziBaru, pinyin: clean(c.pinyin, 600), arti: clean(c.arti, 600),
      pilihan: pilihanBaru, provider: hasil.provider, note: hasil.note };
  }


  if (action === "buatPosterAI") {
    // Mode "AI bikinin lengkap": pengguna cukup menulis tema/tujuan, AI
    // mengisi semua teks poster + memilih gaya, DAN wajib menjelaskan
    // kenapa judul/teks/gaya itu dipilih, maksud tiap bagian, cara
    // memakai, dan tips perbaikan. Hasil tanpa penjelasan tidak boleh
    // lolos: bagian penjelasan yang kosong dilengkapi server.
    const GAYA_POSTER = ["pengumuman", "lomba", "jadwal", "motivasi", "acara",
      "promo", "minimalis", "ramai", "elegan", "pastel", "retro", "corporate",
      "islami", "natal", "edukasi", "umkm"];
    const NAMA_GAYA_POSTER = { pengumuman: "Pengumuman", lomba: "Lomba",
      jadwal: "Jadwal", motivasi: "Motivasi", acara: "Acara", promo: "Promo",
      minimalis: "Minimalis", ramai: "Ramai Warna", elegan: "Elegan Gelap",
      pastel: "Pastel Lucu", retro: "Retro", corporate: "Corporate",
      islami: "Islami", natal: "Natal/Event", edukasi: "Edukasi",
      umkm: "Promo UMKM" };
    const tema = clean(body.tema, 600);
    if (!tema)
      throw { status: 400, message: "Tulis tema atau tujuan posternya dulu ya, contoh: lomba futsal antar kelas hari Sabtu." };
    const gayaPilihan = GAYA_POSTER.includes(clean(body.gaya, 30)) ? clean(body.gaya, 30) : "";
    const UKURAN_POSTER = ["persegi", "potret", "story", "lebar", "a4"];
    const ukuranPilihan = UKURAN_POSTER.includes(clean(body.ukuran, 20)) ? clean(body.ukuran, 20) : "";
    const warnaPilihan = clean(body.warnaDominan, 40);
    const detailTambahan = clean(body.detail, 300);
    const system = bahasaAwal(body) +
      "Kamu desainer poster sekaligus penjelasnya untuk orang awam. Pengguna hanya memberi tema/tujuan; " +
      "kamu buatkan posternya SECARA LENGKAP dan WAJIB sertakan penjelasannya. Jangan hasil doang tanpa penjelasan. " +
      "Judul maksimal 6 kata, besar dan langsung menarik perhatian. Subjudul satu kalimat pendek. " +
      "Isi 2-4 baris singkat (pisahkan baris dengan \\n), jangan dinding teks. Ajakan satu kalimat tindakan yang jelas " +
      "(mis. daftar sekarang, hubungi..., datang ya). Detail berisi tanggal/tempat/kontak bila disebut pengguna; " +
      "bila tidak disebut, tulis ajakan waktu yang wajar tanpa mengarang tanggal, alamat, harga, atau nomor kontak. " +
      (gayaPilihan ? "Gaya poster WAJIB pakai: " + gayaPilihan + ". "
        : "Pilih gaya poster paling cocok dari daftar ini: " + GAYA_POSTER.join(", ") + ". ") +
      (warnaPilihan ? "Warna dominan yang diminta pengguna: " + warnaPilihan + ". "
        : "Pilih warna dominan yang cocok dengan tema dan sebutkan namanya. ") +
      "PENJELASAN WAJIB LENGKAP, semua bagian terisi dengan bahasa sederhana: kenapaJudul (kenapa judul itu dipilih), " +
      "kenapaTeks (kenapa subjudul, isi, dan ajakan ditulis begitu), kenapaGayaWarna (kenapa gaya dan warna itu cocok), " +
      "maksudBagian (maksud tiap bagian poster: judul, subjudul, isi, ajakan, detail), " +
      "caraPakai (langkah memakai/menyebarkan poster ini), tips (tips memperbaiki poster ini bila mau diubah). " +
      "Balas HANYA JSON valid tanpa teks lain berbentuk: " +
      '{"judul":"...","subjudul":"...","isi":"baris 1\\nbaris 2","ajakan":"...","detail":"...",' +
      '"gaya":"satu id gaya dari daftar","ukuran":"persegi|potret|story|lebar|a4","warnaDominan":"nama warna",' +
      '"penjelasan":{"kenapaJudul":"...","kenapaTeks":"...","kenapaGayaWarna":"...",' +
      '"maksudBagian":[{"bagian":"Judul","maksud":"..."}],' +
      '"caraPakai":["langkah 1","langkah 2"],"tips":["tips 1","tips 2"]}} ' +
      "Semua teks poster dan penjelasan mengikuti bahasa jawaban wajib di atas." + bahasaAkhir(body);
    const hasil = await askAI(system,
      "Tema/tujuan poster: " + tema +
      "\nGaya pilihan pengguna: " + (gayaPilihan || "bebas, AI pilihkan yang paling cocok") +
      "\nUkuran pilihan pengguna: " + (ukuranPilihan || "bebas, AI pilihkan") +
      "\nWarna dominan pilihan pengguna: " + (warnaPilihan || "bebas, AI pilihkan") +
      "\nDetail tambahan (tanggal/tempat/kontak): " + (detailTambahan || "(tidak disebut)"),
      body, { maxTokens: 2600 });
    const match = hasil.text.match(/\{[\s\S]*\}/);
    if (!match) throw { status: 502, message: "AI tidak mengembalikan poster yang valid. Coba lagi." };
    let poster;
    try { poster = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "AI tidak mengembalikan poster yang valid. Coba lagi." }; }
    const judul = clean(poster.judul, 120);
    if (!judul) throw { status: 502, message: "AI tidak mengembalikan poster yang valid. Coba lagi." };
    const gaya = gayaPilihan ||
      (GAYA_POSTER.includes(clean(poster.gaya, 30)) ? clean(poster.gaya, 30) : "pengumuman");
    const ukuran = ukuranPilihan ||
      (UKURAN_POSTER.includes(clean(poster.ukuran, 20)) ? clean(poster.ukuran, 20) : "persegi");
    const subjudul = clean(poster.subjudul, 200);
    const isi = clean(poster.isi, 600);
    const ajakan = clean(poster.ajakan, 200);
    const detail = clean(poster.detail, 200) || detailTambahan;
    const warnaDominan = clean(poster.warnaDominan, 60) || warnaPilihan;
    const pj = poster.penjelasan && typeof poster.penjelasan === "object" ? poster.penjelasan : {};
    const daftarTeks = (x, maksItem, maksPanjang) => (Array.isArray(x) ? x : [])
      .map((v) => clean(v, maksPanjang)).filter(Boolean).slice(0, maksItem);
    let maksudBagian = (Array.isArray(pj.maksudBagian) ? pj.maksudBagian : [])
      .map((m) => ({ bagian: clean(m && m.bagian, 60), maksud: clean(m && m.maksud, 400) }))
      .filter((m) => m.bagian && m.maksud).slice(0, 8);
    if (!maksudBagian.length) maksudBagian = [
      { bagian: "Judul", maksud: "Bagian paling besar, tugasnya menghentikan mata orang dan menyampaikan inti poster: " + judul + "." },
      { bagian: "Subjudul", maksud: "Menjelaskan judul dalam satu kalimat supaya orang langsung paham poster ini untuk siapa." },
      { bagian: "Isi", maksud: "Detail penting yang perlu diketahui pembaca, ditulis singkat supaya cepat dibaca." },
      { bagian: "Ajakan", maksud: "Memberi tahu pembaca harus melakukan apa setelah membaca poster ini." },
      { bagian: "Detail", maksud: "Info praktis seperti waktu, tempat, atau kontak supaya orang bisa bertindak." },
    ];
    const penjelasan = {
      kenapaJudul: clean(pj.kenapaJudul, 800) ||
        "Judul \"" + judul + "\" dipilih karena singkat, langsung menyebut inti tema, dan gampang dibaca dari jauh.",
      kenapaTeks: clean(pj.kenapaTeks, 1000) ||
        "Subjudul, isi, dan ajakan ditulis pendek-pendek supaya poster enak dibaca sekilas: subjudul menjelaskan untuk siapa, isi memberi detail penting, ajakan memberi tahu langkah berikutnya.",
      kenapaGayaWarna: clean(pj.kenapaGayaWarna, 800) ||
        "Gaya " + (NAMA_GAYA_POSTER[gaya] || gaya) + (warnaDominan ? " dengan warna dominan " + warnaDominan : "") +
        " dipilih karena suasananya cocok dengan tema poster ini dan teksnya tetap kontras terbaca.",
      maksudBagian,
      caraPakai: daftarTeks(pj.caraPakai, 6, 300).length ? daftarTeks(pj.caraPakai, 6, 300) : [
        "Periksa lagi judul, tanggal, tempat, dan kontaknya, edit langsung di kolom teks bila ada yang kurang pas.",
        "Unduh PNG-nya, lalu bagikan ke WhatsApp, media sosial, atau cetak dan tempel di tempat yang ramai dilewati orang.",
        "Untuk story/status pakai ukuran Story, untuk feed pakai Persegi atau Potret, untuk dicetak pakai A4.",
      ],
      tips: daftarTeks(pj.tips, 6, 300).length ? daftarTeks(pj.tips, 6, 300) : [
        "Jangan tambah teks terlalu banyak; poster yang bagus terbaca dalam 3 detik.",
        "Pastikan tanggal, tempat, dan kontak benar sebelum disebar.",
        "Kalau mau lebih menarik, tambah gambar latar yang sesuai tema, tapi jaga teks tetap terbaca.",
      ],
    };
    return { judul, subjudul, isi, ajakan, detail, gaya, ukuran, warnaDominan,
      penjelasan, provider: hasil.provider, note: hasil.note };
  }

  if (action === "buatPresentasi") {
    // Mode lengkap: AI menyusun judul, outline, isi tiap slide, catatan
    // pembicara tiap slide, penutup + tanya jawab, DAN wajib penjelasan:
    // kenapa judul/tema dipilih, maksud tiap slide, cara menyampaikan,
    // tips perbaikan. Penjelasan kosong dilengkapi server, tidak boleh
    // hasil doang tanpa penjelasan.
    const TEMA_SLIDE = ["teal", "minimalis", "corporate", "edukasi", "elegan",
      "pastel", "retro", "teknologi", "alam", "hijau", "biru", "oranye", "gelap"];
    const GAYA_BAHASA = { santai: "santai dan ramah seperti ngobrol dengan teman",
      formal: "formal dan sopan untuk acara resmi/kantor",
      akademik: "akademik dan runtut untuk tugas sekolah/kuliah, istilah dijelaskan",
      anak: "sangat sederhana untuk anak-anak, kata pendek dan contoh sehari-hari" };
    const judul = clean(body.judul, 120);
    const topik = clean(body.topik, 2000);
    if (!judul && !topik) throw { status: 400, message: "Tulis judul atau topik presentasinya dulu ya." };
    const jumlah = [4, 5, 6, 8, 10, 12].includes(Number(body.jumlah)) ? Number(body.jumlah) : 6;
    const temaPilihan = TEMA_SLIDE.includes(clean(body.tema, 30)) ? clean(body.tema, 30) : "";
    const gayaBahasa = GAYA_BAHASA[clean(body.gayaBahasa, 20)] ? clean(body.gayaBahasa, 20) : "santai";
    const system = bahasaAwal(body) +
      "Kamu pembuat presentasi lengkap sekaligus penjelasnya. Buatkan presentasi SECARA LENGKAP dan WAJIB sertakan penjelasannya. " +
      "Jangan hasil doang tanpa penjelasan. Susun tepat " + jumlah + " slide: slide pertama sampul (judul presentasi, poin kosong), " +
      "slide terakhir penutup berisi kesimpulan dan ajakan tanya jawab, slide di tengah membahas topiknya berurutan dari dasar ke lanjutan. " +
      "Tiap slide isi 3-5 poin singkat dan jelas, satu poin maksimal 12 kata. " +
      "Gaya bahasa: " + GAYA_BAHASA[gayaBahasa] + ". " +
      (temaPilihan ? "Tema slide WAJIB pakai: " + temaPilihan + ". "
        : "Pilih tema slide paling cocok dari daftar ini: " + TEMA_SLIDE.join(", ") + ". ") +
      "Buat juga outline (daftar urutan bahasan), dan catatan pembicara untuk SETIAP slide: maksud slide itu, " +
      "apa yang diucapkan pembicara, dan contoh/penjelasan tambahan yang tidak muat di slide. " +
      "PENJELASAN WAJIB LENGKAP: kenapaJudul (kenapa judul itu dipilih), kenapaTema (kenapa tema slide itu cocok), " +
      "caraMenyampaikan (langkah menyampaikan presentasi ini dari pembuka sampai penutup), " +
      "tips (tips memperbaiki/menyampaikan presentasi ini), tanyaJawab (contoh pertanyaan yang mungkin ditanya penonton + jawaban singkatnya). " +
      "Balas HANYA JSON valid tanpa teks lain berbentuk: " +
      '{"judul":"judul presentasi","subjudul":"satu kalimat pembuka","tema":"satu id tema dari daftar",' +
      '"outline":["bahasan 1","bahasan 2"],' +
      '"slides":[{"judul":"judul slide","poin":["poin 1","poin 2"],"catatan":"maksud slide + yang diucapkan pembicara"}],' +
      '"penjelasan":{"kenapaJudul":"...","kenapaTema":"...",' +
      '"caraMenyampaikan":["langkah 1","langkah 2"],"tips":["tips 1","tips 2"],' +
      '"tanyaJawab":[{"tanya":"...","jawab":"..."}]}} ' +
      "Semua isi dan penjelasan mengikuti bahasa jawaban wajib di atas." + bahasaAkhir(body);
    const hasil = await askAI(system,
      "Judul: " + (judul || "(bebas, AI buatkan)") + "\nTopik/poin utama: " + (topik || judul) +
      "\nJumlah slide: " + jumlah + "\nTema pilihan pengguna: " + (temaPilihan || "bebas, AI pilihkan") +
      "\nGaya bahasa: " + gayaBahasa, body, { maxTokens: 4200 });
    const match = hasil.text.match(/\{[\s\S]*\}/);
    if (!match) throw { status: 502, message: "AI tidak mengembalikan presentasi yang valid. Coba lagi." };
    let pres;
    try { pres = JSON.parse(match[0]); }
    catch { throw { status: 502, message: "AI tidak mengembalikan presentasi yang valid. Coba lagi." }; }
    const slides = (Array.isArray(pres.slides) ? pres.slides : [])
      .map((sl) => ({ judul: clean(sl.judul, 120),
        poin: (Array.isArray(sl.poin) ? sl.poin : []).map((x) => clean(x, 160)).filter(Boolean).slice(0, 6),
        catatan: clean(sl.catatan, 900) }))
      .filter((sl) => sl.judul)
      .slice(0, 12);
    if (slides.length < 2) throw { status: 502, message: "AI tidak mengembalikan presentasi yang valid. Coba lagi." };
    // Catatan pembicara wajib ada di tiap slide.
    slides.forEach((sl, i) => {
      if (!sl.catatan) sl.catatan = i === 0
        ? "Sampul: sapa penonton, sebutkan judul dan tujuan presentasi ini dalam satu-dua kalimat, lalu lanjut ke slide berikutnya."
        : i === slides.length - 1
        ? "Penutup: simpulkan poin terpenting presentasi ini, ucapkan terima kasih, lalu buka sesi tanya jawab."
        : "Jelaskan poin-poin slide \"" + sl.judul + "\" satu per satu dengan contoh sederhana, jangan hanya membaca teks di slide.";
    });
    const judulAkhir = clean(pres.judul, 120) || judul || slides[0].judul;
    const tema = temaPilihan ||
      (TEMA_SLIDE.includes(clean(pres.tema, 30)) ? clean(pres.tema, 30) : "teal");
    const daftarTeks = (x, maksItem, maksPanjang) => (Array.isArray(x) ? x : [])
      .map((v) => clean(v, maksPanjang)).filter(Boolean).slice(0, maksItem);
    const outline = daftarTeks(pres.outline, 12, 160).length
      ? daftarTeks(pres.outline, 12, 160)
      : slides.map((sl) => sl.judul);
    const pj = pres.penjelasan && typeof pres.penjelasan === "object" ? pres.penjelasan : {};
    let tanyaJawab = (Array.isArray(pj.tanyaJawab) ? pj.tanyaJawab : [])
      .map((t) => ({ tanya: clean(t && t.tanya, 300), jawab: clean(t && t.jawab, 600) }))
      .filter((t) => t.tanya && t.jawab).slice(0, 6);
    if (!tanyaJawab.length) tanyaJawab = [
      { tanya: "Apa inti terpenting dari presentasi ini?",
        jawab: "Sebutkan satu kesimpulan utama dari slide penutup, lalu hubungkan dengan contoh yang paling dekat dengan penonton." },
      { tanya: "Bisa beri contoh nyatanya?",
        jawab: "Ambil satu contoh sehari-hari dari catatan pembicara di slide yang relevan dan jelaskan singkat." },
    ];
    const penjelasan = {
      kenapaJudul: clean(pj.kenapaJudul, 800) ||
        "Judul \"" + judulAkhir + "\" dipilih karena langsung menyebut topiknya dan membuat penonton tahu presentasi ini membahas apa.",
      kenapaTema: clean(pj.kenapaTema, 800) ||
        "Tema slide " + tema + " dipilih karena suasananya cocok dengan topik dan gaya bahasa " + gayaBahasa +
        ", dan teksnya kontras sehingga enak dibaca dari jauh.",
      maksudTiapSlide: slides.map((sl, i) => ({
        slide: i + 1, judul: sl.judul, maksud: sl.catatan })),
      caraMenyampaikan: daftarTeks(pj.caraMenyampaikan, 8, 400).length
        ? daftarTeks(pj.caraMenyampaikan, 8, 400) : [
          "Buka dengan sapaan dan sebutkan tujuan presentasi dalam satu kalimat.",
          "Sampaikan tiap slide memakai catatan pembicara, jangan hanya membaca poin di slide.",
          "Beri contoh sederhana di slide yang materinya berat, lalu cek penonton masih mengikuti.",
          "Tutup dengan kesimpulan, terima kasih, dan buka tanya jawab.",
        ],
      tips: daftarTeks(pj.tips, 6, 300).length ? daftarTeks(pj.tips, 6, 300) : [
        "Latihan sekali dengan suara keras sambil melihat catatan pembicara tiap slide.",
        "Jangan menambah poin terlalu banyak di satu slide; satu slide satu ide utama.",
        "Siapkan jawaban untuk pertanyaan di bagian tanya jawab sebelum tampil.",
      ],
      tanyaJawab,
    };
    return { judul: judulAkhir, subjudul: clean(pres.subjudul, 200), tema, gayaBahasa,
      outline, slides, penjelasan, provider: hasil.provider, note: hasil.note };
  }

  if (action === "duelKuis") {
    // Duel online butuh penyimpanan bersama; tanpa Upstash hanya bisa
    // main lokal bergantian di satu perangkat (frontend yang menangani).
    if (!USE_UPSTASH) return { tersedia: false };
    const duelKey = (code) => "ab:duel:" + code;
    const publikDuel = (d) => ({
      code: d.code, subject: d.subject, status: d.status,
      soal: d.soal.map((q) => d.status === "selesai"
        ? q : { soal: q.soal, pilihan: q.pilihan }),
      pemain: d.pemain.map((p) => ({ id: p.id, nama: p.nama, skor: p.skor,
        benar: p.benar, terjawab: p.jawaban.length, selesai: p.selesai })),
    });
    if (body.mode === "status") return { tersedia: true };
    if (body.mode === "buat") {
      const subject = clean(body.subject, 60) || "Umum";
      const jumlah = [5, 10].includes(Number(body.jumlah)) ? Number(body.jumlah) : 10;
      const system = bahasaAwal(body) + "Kamu pembuat soal kuis duel " + subject + " untuk pelajar. " +
        "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
        '[{"soal":"...","pilihan":["A","B","C","D"],"jawaban":0,"pembahasan":"singkat"}] ' +
        "jawaban adalah indeks 0-3 pilihan yang benar. Soal singkat, bervariasi, hanya satu jawaban benar, " +
        "pengecoh masuk akal. Isi soal, pilihan, dan pembahasan mengikuti bahasa jawaban wajib di atas." +
        bahasaAkhir(body);
      const hasil = await askAI(system, "Buat " + jumlah + " soal kuis duel " + subject + ".", body);
      const match = hasil.text.match(/\[[\s\S]*\]/);
      if (!match) throw { status: 502, message: "AI tidak mengembalikan soal duel yang valid. Coba lagi." };
      let soal;
      try { soal = JSON.parse(match[0]); }
      catch { throw { status: 502, message: "AI tidak mengembalikan soal duel yang valid. Coba lagi." }; }
      soal = (Array.isArray(soal) ? soal : [])
        .map((q) => ({ soal: clean(q.soal, 600),
          pilihan: (Array.isArray(q.pilihan) ? q.pilihan : []).slice(0, 4).map((x) => clean(x, 300)),
          jawaban: Math.max(0, Math.min(3, Number(q.jawaban) || 0)),
          pembahasan: clean(q.pembahasan, 600) }))
        .filter((q) => q.soal && q.pilihan.length === 4 && q.pilihan.every(Boolean))
        .slice(0, jumlah);
      if (!soal.length) throw { status: 502, message: "AI tidak mengembalikan soal duel yang valid. Coba lagi." };
      let code = roomCode();
      for (let i = 0; i < 5 && (await storeGet(duelKey(code))); i++) code = roomCode();
      const pid = uid();
      const duel = { code, subject, soal, status: "menunggu", createdAt: now(),
        pemain: [{ id: pid, nama: clean(body.nama, 40) || "Pemain 1",
          skor: 0, benar: 0, jawaban: [], selesai: false }] };
      await storeSetEx(duelKey(code), duel, 2 * 60 * 60);
      return { tersedia: true, code, pid, duel: publikDuel(duel) };
    }
    const code = clean(body.code, 10).toUpperCase();
    const duel = code ? await storeGet(duelKey(code)) : null;
    if (!duel) throw { status: 404, message: "Kode duel tidak ditemukan atau sudah kedaluwarsa. Cek lagi kodenya." };
    if (body.mode === "gabung") {
      if (duel.pemain.length >= 2)
        throw { status: 409, message: "Duel ini sudah penuh (2 pemain)." };
      const pid = uid();
      let nama = clean(body.nama, 40) || "Pemain 2";
      if (duel.pemain[0].nama.toLowerCase() === nama.toLowerCase()) nama += " 2";
      duel.pemain.push({ id: pid, nama, skor: 0, benar: 0, jawaban: [], selesai: false });
      duel.status = "main";
      await storeSetEx(duelKey(code), duel, 2 * 60 * 60);
      return { tersedia: true, code, pid, duel: publikDuel(duel) };
    }
    const pid = clean(body.pid, 60);
    const saya = duel.pemain.find((p) => p.id === pid);
    if (!saya) throw { status: 403, message: "Kamu bukan pemain duel ini." };
    if (body.mode === "jawab") {
      if (duel.status !== "main") throw { status: 409, message: "Duel belum mulai atau sudah selesai." };
      const i = Number(body.i);
      if (i !== saya.jawaban.length || i < 0 || i >= duel.soal.length)
        throw { status: 409, message: "Soal ini sudah dijawab atau belum gilirannya." };
      const pilihan = Math.max(0, Math.min(3, Number(body.pilihan) || 0));
      const ms = Math.max(0, Math.min(60000, Number(body.ms) || 0));
      const benar = pilihan === duel.soal[i].jawaban;
      if (benar) {
        saya.benar++;
        saya.skor += 100 + Math.max(0, 50 - Math.floor(ms / 300));
      }
      saya.jawaban.push({ pilihan, benar, ms });
      if (saya.jawaban.length >= duel.soal.length) saya.selesai = true;
      if (duel.pemain.length === 2 && duel.pemain.every((p) => p.selesai))
        duel.status = "selesai";
      await storeSetEx(duelKey(code), duel, 2 * 60 * 60);
      return { tersedia: true, duel: publikDuel(duel) };
    }
    return { tersedia: true, duel: publikDuel(duel) };
  }

  if (action === "createRoom") {
    let code = roomCode();
    for (let i = 0; i < 5 && (await getRoomMeta(code)); i++) code = roomCode();
    const pid = uid();
    const name = clean(body.displayName, 40) || "Anggota";
    const room = {
      code,
      name: clean(body.name, 80) || "Grup belajar",
      subject: clean(body.subject, 60) || "Umum",
      task: clean(body.task, 300),
      creatorId: pid,
      participantIds: [pid],
      pinned: [],
      createdAt: now(),
    };
    await storeSet(roomKey(code), room);
    await storeSet(partKey(code, pid), {
      id: pid, name, joinedAt: now(), lastSeen: now(), inCall: false, muted: true, voiceMode: "Normal",
    });
    await appendMessage(code, {
      type: "system", senderId: "system", senderName: "Sistem",
      text: name + " membuat ruang ini. Kode undangan: " + code,
    });
    return { code, pid, room };
  }

  if (action === "joinRoom") {
    const code = clean(body.code, 10).toUpperCase();
    const room = await getRoomMeta(code);
    if (!room) throw { status: 404, message: "Kode ruang tidak ditemukan. Cek lagi kodenya." };
    // anggota tidak dibatasi; nama kembar diberi nomor
    const participants = await getParticipants(room);
    let name = clean(body.displayName, 40) || "Anggota";
    const names = new Set(participants.map((p) => p.name.toLowerCase()));
    if (names.has(name.toLowerCase())) {
      let n = 2;
      while (names.has((name + " " + n).toLowerCase())) n++;
      name = name + " " + n;
    }
    const pid = uid();
    room.participantIds.push(pid);
    await storeSet(roomKey(code), room);
    await storeSet(partKey(code, pid), {
      id: pid, name, joinedAt: now(), lastSeen: now(), inCall: false, muted: true, voiceMode: "Normal",
    });
    await appendMessage(code, {
      type: "system", senderId: "system", senderName: "Sistem", text: name + " gabung ruang.",
    });
    return { code, pid, name, room };
  }

  // semua aksi di bawah butuh anggota ruang
  const code = clean(body.code, 10).toUpperCase();
  const pid = clean(body.pid, 60);
  const room = await requireMember(code, pid);

  if (action === "getRoom") {
    await touchParticipant(code, pid);
    const quiz = await tickQuiz(room); // duluan, biar pengumuman pemenang langsung ikut terkirim
    const participants = await getParticipants(room);
    const messages = await listRange(msgsKey(code), -120, -1);
    const reactionsArr = await storeGetMany(messages.map((m) => reactKey(code, m.id)));
    const reactions = {};
    messages.forEach((m, i) => { if (reactionsArr[i]) reactions[m.id] = reactionsArr[i]; });
    let quizPublic = null;
    if (quiz) {
      const progs = await quizProgressList(room, quiz);
      const myProg = progs.find((p) => p.pid === pid);
      quizPublic = publicQuiz(quiz, myProg, leaderboard(room, participants, progs, quiz));
      // siapa saja yang sudah jawab soal berjalan (buat avatar di lobi/soal)
      quizPublic.answeredPids = progs
        .filter((p) => p.answers && p.answers[quiz.current])
        .map((p) => p.pid);
    }
    return {
      room,
      participants: participants.map((p) => Object.assign({}, p, { online: now() - p.lastSeen < 15000 })),
      messages,
      reactions,
      quiz: quizPublic,
      quizRank: await getQuizRank(code),
      serverNow: now(),
    };
  }

  if (action === "sendMessage") {
    const me = await touchParticipant(code, pid);
    const text = clean(body.text, 2000);
    const image = typeof body.image === "string" && body.image.startsWith("data:image/") && body.image.length < 900000
      ? body.image : null;
    if (!text && !image) throw { status: 400, message: "Pesan kosong." };
    const msg = await appendMessage(code, {
      type: image ? "image" : "text",
      senderId: pid, senderName: me.name, text, image,
    });
    let tutorMsg = null;
    if (body.askTutor) {
      const recent = await listRange(msgsKey(code), -15, -1);
      const context = recent
        .filter((m) => m.type === "text")
        .map((m) => m.senderName + ": " + m.text)
        .join("\n");
      const system = bahasaAwal(body) +
        "Kamu Tutor AI di grup diskusi belajar. Pelajaran grup: " + room.subject +
        ". Materi/tugas yang dibahas: " + (room.task || "-") +
        ". Jawab pertanyaan anggota dengan jelas dan ringkas, jawabanmu dibaca semua anggota grup. " +
        "Bimbing langkah demi langkah, jangan langsung kasih jawaban akhir untuk soal PR; cek pemahaman anggota dengan satu pertanyaan singkat bila cocok. " +
        "Kalau ada yang belum paham, jelaskan ulang dengan contoh yang berbeda." +
        STRUKTUR_PROMPT + (aiDeep(body) ? DEEP_PROMPT : "") + PLAIN + bahasaAkhir(body);
      const autoDeep = deepOtomatis(body, text, room.subject);
      const systemDeep = autoDeep && !system.includes("berpikir mendalam")
        ? system + DEEP_PROMPT : system;
      const hasil = await askAI(systemDeep, "Obrolan grup terakhir:\n" + context + "\n\nPertanyaan: " + text, body);
      const reply = cleanReply(hasil.text) + hasil.note +
        (autoDeep ? CATATAN_DEEP_AUTO[bahasaJawaban(body)] : "");
      tutorMsg = await appendMessage(code, {
        type: "tutor", senderId: "tutor", senderName: "Tutor AI", text: reply,
      });
    }
    return { message: msg, tutorMessage: tutorMsg };
  }

  if (action === "togglePin") {
    const msgId = clean(body.msgId, 60);
    room.pinned = room.pinned.includes(msgId)
      ? room.pinned.filter((x) => x !== msgId)
      : room.pinned.concat(msgId).slice(-20);
    await storeSet(roomKey(code), room);
    return { pinned: room.pinned };
  }

  if (action === "toggleReaction") {
    const msgId = clean(body.msgId, 60);
    const reaction = ["suka", "setuju", "ide"].includes(body.reaction) ? body.reaction : "suka";
    const cur = (await storeGet(reactKey(code, msgId))) || {};
    if (cur[pid] === reaction) delete cur[pid];
    else cur[pid] = reaction;
    await storeSet(reactKey(code, msgId), cur);
    return { reactions: cur };
  }

  if (action === "updateRoom") {
    room.name = clean(body.name, 80) || room.name;
    room.subject = clean(body.subject, 60) || room.subject;
    room.task = clean(body.task, 300);
    await storeSet(roomKey(code), room);
    return { room };
  }

  if (action === "leaveRoom") {
    const me = await storeGet(partKey(code, pid));
    room.participantIds = room.participantIds.filter((x) => x !== pid);
    if (room.creatorId === pid && room.participantIds.length) room.creatorId = room.participantIds[0];
    await storeSet(roomKey(code), room);
    await storeDel(partKey(code, pid));
    if (me) await appendMessage(code, {
      type: "system", senderId: "system", senderName: "Sistem", text: me.name + " keluar ruang.",
    });
    return { left: true };
  }

  if (action === "deleteRoom") {
    if (room.creatorId !== pid) throw { status: 403, message: "Hanya pembuat ruang yang bisa menghapus ruang." };
    await storeDel(roomKey(code));
    await storeDel(msgsKey(code));
    await storeDel(quizKey(code));
    await storeDel(rankKey(code));
    for (const p of room.participantIds) await storeDel(partKey(code, p));
    return { deleted: true };
  }

  if (action === "setCall") {
    const p = await touchParticipant(code, pid, {
      inCall: Boolean(body.inCall),
      muted: body.muted !== false,
      voiceMode: clean(body.voiceMode, 20) || "Normal",
    });
    return { participant: p };
  }

  if (action === "sendSignal") {
    const to = clean(body.to, 60);
    if (!room.participantIds.includes(to)) throw { status: 400, message: "Tujuan sinyal tidak ada di ruang." };
    await listPush(sigKey(code, to), { from: pid, data: body.data, at: now() });
    return { sent: true };
  }

  if (action === "pollSignals") {
    await touchParticipant(code, pid);
    const signals = await listPopAll(sigKey(code, pid));
    return { signals };
  }

  if (action === "createQuiz") {
    const me = await touchParticipant(code, pid);
    const mode = body.mode === "santai" ? "santai" : "live";
    const source = body.source === "ai" ? "ai" : "custom";
    const timerSec = Math.min(60, Math.max(3, Number(body.timerSec) || 20));
    let questions;
    let aiNote = "";
    let topic = clean(body.topic, 200) || room.task || room.subject;
    if (source === "custom") {
      questions = sanitizeQuestions(body.questions);
    } else {
      const count = [3, 5, 10].includes(Number(body.count)) ? Number(body.count) : 5;
      const recent = await listRange(msgsKey(code), -20, -1);
      const context = recent.filter((m) => m.type === "text").map((m) => m.senderName + ": " + m.text).join("\n");
      const system =
        bahasaAwal(body) + "Kamu pembuat soal kuis. Pelajaran: " + room.subject +
        ". Materi grup: " + (room.task || topic) +
        ". Buat soal yang mengikuti pelajaran dan materi itu serta obrolan grup. " +
        "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
        '[{"text":"soal","options":["A","B","C","D"],"correct":0,"explanation":"pembahasan singkat"}]' +
        " Isi soal, pilihan, dan pembahasan mengikuti bahasa jawaban wajib di atas." + bahasaAkhir(body);
      const hasil = await askAI(system,
        "Buat " + count + " soal pilihan ganda tentang: " + topic +
        "\nObrolan grup terakhir:\n" + context, body);
      const reply = hasil.text;
      aiNote = hasil.note;
      const match = reply.match(/\[[\s\S]*\]/);
      if (!match) throw { status: 502, message: "Tutor AI tidak mengembalikan soal yang valid. Coba lagi." };
      questions = sanitizeQuestions(JSON.parse(match[0]));
    }
    const quiz = {
      id: uid(),
      mode, source,
      subject: room.subject, // pelajaran kuis selalu sama dengan pelajaran grup
      topic,
      hostId: pid, hostName: me.name,
      timerSec,
      questions,
      phase: mode === "live" ? "lobby" : "question",
      current: 0,
      questionStartedAt: null,
      revealAt: null,
      announced: false,
      createdAt: now(),
    };
    await storeSet(quizKey(code), quiz);
    await appendMessage(code, {
      type: "system", senderId: "system", senderName: "Kuis",
      text: me.name + " membuat kuis " + (mode === "live" ? "Live adu cepat" : "Santai") +
        " " + room.subject + " (" + questions.length + " soal" +
        (source === "custom" ? ", soal custom" : ", soal Tutor AI") + "). Buka tab Kuis buat ikut.",
    });
    return { quizId: quiz.id, note: aiNote };
  }

  if (action === "startQuiz") {
    const quiz = await storeGet(quizKey(code));
    if (!quiz) throw { status: 404, message: "Belum ada kuis." };
    if (quiz.hostId !== pid) throw { status: 403, message: "Hanya pembawa acara yang bisa memulai kuis." };
    if (quiz.phase !== "lobby") throw { status: 400, message: "Kuis sudah berjalan." };
    quiz.phase = "question";
    quiz.current = 0;
    quiz.questionStartedAt = now();
    await storeSet(quizKey(code), quiz);
    return { started: true };
  }

  if (action === "answerQuiz") {
    const quiz = await tickQuiz(room);
    if (!quiz) throw { status: 404, message: "Belum ada kuis." };
    const qIndex = Number(body.qIndex);
    const choice = Math.min(3, Math.max(0, Number(body.choice) || 0));
    if (!quiz.questions[qIndex]) throw { status: 400, message: "Soal tidak ada." };
    if (quiz.mode === "live") {
      if (quiz.phase !== "question" || qIndex !== quiz.current)
        throw { status: 400, message: "Soal ini belum gilirannya atau waktunya sudah habis." };
      if (now() >= quiz.questionStartedAt + quiz.timerSec * 1000)
        throw { status: 400, message: "Waktunya sudah habis, tunggu jawaban dibuka." };
    } else if (quiz.phase === "finished") {
      throw { status: 400, message: "Kuis sudah ditutup." };
    }
    let prog = (await storeGet(progKey(code, quiz.id, pid))) || { pid, answers: {}, total: 0 };
    if (prog.answers[qIndex]) throw { status: 400, message: "Jawabanmu sudah terkunci untuk soal ini." };
    const q = quiz.questions[qIndex];
    const correct = choice === q.correct;
    let points = 0;
    if (correct) {
      if (quiz.mode === "live") {
        const elapsed = now() - quiz.questionStartedAt;
        const speedBonus = Math.round(500 * Math.max(0, 1 - elapsed / (quiz.timerSec * 1000)));
        let streak = 1;
        for (let i = qIndex - 1; i >= 0; i--) {
          if (prog.answers[i] && prog.answers[i].correct) streak++;
          else break;
        }
        points = 500 + speedBonus + Math.min(200, (streak - 1) * 50);
      } else points = 100;
    }
    prog.answers[qIndex] = { choice, correct, points, at: now() };
    prog.total = Object.values(prog.answers).reduce((s, a) => s + a.points, 0);
    await storeSet(progKey(code, quiz.id, pid), prog);
    return { recorded: true, pointsHidden: quiz.mode === "live" };
  }

  if (action === "closeQuiz") {
    const quiz = await storeGet(quizKey(code));
    if (!quiz) throw { status: 404, message: "Belum ada kuis." };
    if (quiz.hostId !== pid && room.creatorId !== pid)
      throw { status: 403, message: "Hanya pembuat kuis atau pembuat ruang yang bisa menutup kuis." };
    quiz.phase = "finished";
    quiz.finishedAt = now();
    await recordQuizScores(room, quiz);
    if (!quiz.announced) {
      quiz.announced = true;
      const participants = await getParticipants(room);
      const progs = await quizProgressList(room, quiz);
      const board = leaderboard(room, participants, progs, quiz);
      const winner = board.find((r) => r.answeredCount > 0);
      await appendMessage(code, {
        type: "system", senderId: "system", senderName: "Kuis",
        text: winner
          ? "Kuis ditutup. Pemenang: " + winner.name + " (" + winner.total + " poin). Selamat!"
          : "Kuis ditutup.",
      });
    }
    await storeSet(quizKey(code), quiz);
    return { closed: true };
  }


  throw { status: 400, message: "Aksi tidak dikenal: " + action };
}

module.exports = async (req, res) => {
  if (req.method !== "POST") return fail(res, 405, "Pakai POST.");
  let body = req.body;
  if (!body || typeof body !== "object") {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    try { body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}"); }
    catch { return fail(res, 400, "Body bukan JSON valid."); }
  }
  const xff = req.headers && (req.headers["x-forwarded-for"] || req.headers["x-real-ip"]);
  body._ip = clean(Array.isArray(xff) ? xff[0] : String(xff || "").split(",")[0], 60) ||
    clean(req.socket && req.socket.remoteAddress, 60);
  try {
    const data = await handle(body);
    if (body._jatah) data.jatah = body._jatah;
    ok(res, data);
  } catch (e) {
    if (e && e.status) fail(res, e.status, e.message,
      e.jatah ? { jatah: e.jatah, jatahHabis: Boolean(e.jatahHabis) } : null);
    else fail(res, 500, "Server error: " + (e && e.message ? e.message : String(e)));
  }
};
