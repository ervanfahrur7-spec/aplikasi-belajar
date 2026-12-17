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
function fail(res, status, message) {
  res.statusCode = status;
  res.setHeader("Content-Type", "application/json");
  res.end(JSON.stringify({ ok: false, error: message }));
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

async function groqKey(ownKey, sessionToken) {
  const userKey = typeof ownKey === "string" ? ownKey.trim() : "";
  if (userKey && !/^gsk_[A-Za-z0-9_-]{20,200}$/.test(userKey)) {
    throw { status: 400, message: "Kunci AI sendiri tidak valid. Periksa lagi kunci Groq kamu di menu Otak AI & kunci sendiri." };
  }
  // Kunci per akun: didekripsi di server hanya untuk memanggil Groq atas nama
  // pemilik akun, tidak pernah dikirim kembali ke frontend.
  const accountKey = userKey ? "" : await accountKeyFor(sessionToken, "groq");
  const key = userKey || accountKey || process.env.GROQ_API_KEY || "";
  if (!key) {
    throw {
      status: 503,
      message:
        "Tutor AI belum aktif: masukkan kunci Groq gratis kamu sendiri di menu Otak AI & kunci sendiri.",
    };
  }
  return key;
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

async function askGroq(systemPrompt, userPrompt, ownKey, sessionToken, deep) {
  const key = await groqKey(ownKey, sessionToken);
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
        max_tokens: deep ? 6144 : 2048,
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
  return (data.choices && data.choices[0] && data.choices[0].message.content) || "";
}

// Panggil Gemini API (generativelanguage.googleapis.com). parts: array part
// Gemini ({text} / {inlineData:{mimeType,data}}).
async function askGemini(systemPrompt, parts, ownKey, sessionToken, deep) {
  const key = await geminiKey(ownKey, sessionToken);
  const model = (process.env.GEMINI_MODEL || "gemini-3.8-flash").trim();
  const url = "https://generativelanguage.googleapis.com/v1beta/models/" +
    encodeURIComponent(model) + ":generateContent";
  const buatBody = (pakaiThinking) => {
    const generationConfig = {
      temperature: deep ? 0.5 : 0.6,
      maxOutputTokens: deep ? 12288 : 4096,
    };
    // Berpikir mendalam: thinking budget besar bila model/API mendukungnya.
    if (deep && pakaiThinking) generationConfig.thinkingConfig = { thinkingBudget: 24576 };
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
      throw { status: 502, gemini: true, quota: true, message: "Kuota Gemini gratis kamu lagi habis/terlalu ramai (kuota gratisnya memang kecil, sekitar 20 chat per hari untuk model Flash). Tunggu sampai kuota pulih, atau pindah ke Groq di menu Otak AI." };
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
async function askAI(systemPrompt, userPrompt, body) {
  const deep = aiDeep(body);
  if (aiProvider(body) === "gemini") {
    try {
      const text = await askGemini(systemPrompt, [{ text: userPrompt }],
        body.geminiKey, body.sessionToken, deep);
      return { text, provider: "gemini", note: "" };
    } catch (e) {
      if (!aiFallback(body)) throw e;
      try {
        const text = await askGroq(systemPrompt, userPrompt, body.groqKey, body.sessionToken, deep);
        return { text, provider: "groq",
          note: "\n\nCatatan: Gemini lagi tidak bisa dipakai (" + (e.message || "error") +
            ") Jadi jawaban ini pakai Groq, karena mode otomatis pindah ke Groq kamu nyalakan." };
      } catch (e2) {
        throw { status: 502, message: (e.message || "Gemini gagal.") +
          " Otomatis pindah ke Groq juga gagal: " + (e2.message || "Groq gagal.") };
      }
    }
  }
  const text = await askGroq(systemPrompt, userPrompt, body.groqKey, body.sessionToken, deep);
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
        body.geminiKey, body.sessionToken, deep);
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
  const key = await groqKey(body.groqKey, body.sessionToken);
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
        max_tokens: deep ? 3000 : 1500,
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
  body && body.bahasa === "en" ? "en" : body && body.bahasa === "zh" ? "zh" : "id";
const BAHASA_PROMPT = {
  id: " Jawab dalam Bahasa Indonesia yang jelas dan ramah.",
  en: " Answer in clear, friendly English, even if the student writes in Indonesian.",
  zh: " 请用简体中文清楚、友好地回答，即使学生用印尼语提问。",
};
const STRUKTUR_PROMPT =
  " FORMAT JAWABAN (wajib, biar tidak bikin pusing): " +
  "paragraf pendek saja, maksimal 2 kalimat per paragraf, lalu baris kosong antarparagraf. " +
  "JANGAN membuat dinding teks panjang. Satu ide per paragraf. " +
  "Kalau ada langkah pengerjaan, tulis langkah bernomor (1. 2. 3.), SATU langkah satu baris, " +
  "tiap langkah singkat: apa yang dilakukan + hasil/rumusnya, alasan cukup sepotong kalimat. " +
  "Pakai judul bagian singkat hanya bila jawaban panjang, contoh 'Cara mengerjakan:' atau 'Contoh:' di baris sendiri. " +
  "Mulai langsung dari inti jawaban 1 kalimat, jangan basa-basi panjang. " +
  "Contoh dan kesalahan umum cukup bila benar-benar membantu, masing-masing maksimal 2 kalimat. " +
  "Untuk soal hitungan: tampilkan substitusi angka di langkahnya, lalu verifikasi diri sebelum final " +
  "(substitusi balik atau cara lain, cek satuan dan kewajaran hasil; bila tidak cocok perbaiki dulu), " +
  "tulis baris ceknya singkat, dan akhiri dengan baris terpisah 'Jawaban akhir: ...' (sesuaikan bahasa jawaban). " +
  "Bahasa sederhana sesuai tingkat siswa, kalimat pendek, hindari istilah rumit tanpa penjelasan. " +
  "Sesuaikan panjang dengan sulitnya soal: soal mudah cukup beberapa baris, jangan bertele-tele. " +
  "Khusus mode kuis/latihan/flashcard, ikuti format mode itu dan tetap beri baris kosong antarsoal/kartu.";
const DEEP_PROMPT =
  " Mode berpikir mendalam aktif: analisis soal dari beberapa sudut pandang sebelum menjawab, " +
  "pertimbangkan cara alternatif dan pilih yang paling mudah dipahami siswa, jelaskan kenapa cara itu bekerja, " +
  "verifikasi jawaban akhir dengan cara lain (misalnya substitusi balik atau perkiraan kasar), " +
  "dan tutup dengan satu soal latihan serupa yang lebih ringan plus petunjuknya (tanpa jawaban) agar siswa mencoba sendiri.";

function tutorSystem(subject, level, mode, body) {
  return "Kamu tutor belajar untuk siswa tingkat " + level +
    ", pelajaran " + subject + ". " + (LEVEL_PROMPT[level] || LEVEL_PROMPT.SMA) +
    BAHASA_PROMPT[bahasaJawaban(body)] + STRUKTUR_PROMPT +
    " Kalau siswa bilang belum paham, jangan mengulang penjelasan yang sama: pakai contoh atau cara pandang yang berbeda, lebih sederhana, lalu cek lagi. " +
    "Sesekali saja (tidak setiap pesan, kira-kira setelah penjelasan materi yang penting) akhiri dengan satu pertanyaan cek singkat untuk memastikan siswa paham. " +
    "Kalau pertanyaan siswa kurang jelas, tanyakan klarifikasi singkat daripada mengarang. " +
    MODE_PROMPT[mode] + (aiDeep(body) ? DEEP_PROMPT : "");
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
      geminiModel: (process.env.GEMINI_MODEL || "gemini-3.8-flash").trim(),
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
    // Konteks: 30 pesan terakhir, tapi tiap pesan dipotong dan total dibatasi
    // supaya token tidak membengkak; pesan lama diringkas jadi daftar topik.
    const semuaHistory = Array.isArray(body.history) ? body.history : [];
    const history = semuaHistory.slice(-30);
    let histText = history
      .map((h) => (h.role === "user" ? "Siswa: " : "Tutor: ") + clean(h.text, 700))
      .join("\n");
    if (histText.length > 9000) histText = histText.slice(-9000);
    const topikLama = semuaHistory.slice(0, -30)
      .filter((h) => h.role === "user")
      .map((h) => clean(h.text, 80)).filter(Boolean).slice(-6);
    const ringkasTopik = topikLama.length
      ? "Topik yang sudah dibahas sebelumnya di percakapan ini: " + topikLama.join("; ") + ".\n"
      : "";
    const system = tutorSystem(subject, level, mode, body) + PLAIN;
    const user = ringkasTopik + (histText ? "Obrolan sebelumnya:\n" + histText + "\n\n" : "") +
      "Pertanyaan siswa sekarang:\n" + clean(body.message, 4000);
    const hasil = await askAI(system, user, body);
    return { reply: cleanReply(hasil.text) + hasil.note +
      (autoDeep ? CATATAN_DEEP_AUTO[bahasaJawaban(body)] : ""),
      provider: hasil.provider, deepAuto: autoDeep };
  }

  if (action === "fotoSoal") {
    const subject = clean(body.subject, 60) || "Umum";
    const level = clean(body.level, 30) || "SMA";
    const note = clean(body.note, 1000);
    const autoDeep = deepOtomatis(body, note + " " + subject, subject);
    const system =
      "Kamu tutor belajar untuk siswa tingkat " + level +
      ", pelajaran " + subject + ". Baca soal pada gambar, tulis ulang bunyi soalnya secara singkat, " +
      "lalu jawab langkah demi langkah dengan penjelasan alasannya sampai jawaban akhir. " +
      "Kalau gambar buram atau soalnya tidak terbaca, katakan terus terang bagian mana yang tidak terbaca " +
      "dan minta foto yang lebih jelas, jangan mengarang soal. " +
      (LEVEL_PROMPT[level] || "") + BAHASA_PROMPT[bahasaJawaban(body)] + STRUKTUR_PROMPT +
      (aiDeep(body) ? DEEP_PROMPT : "") + PLAIN;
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
      "Kamu pembuat flashcard hafalan berbahasa Indonesia untuk siswa tingkat " + level +
      ", pelajaran " + subject + ". Sisi depan berisi pertanyaan/istilah singkat, sisi belakang jawaban ringkas. " +
      "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
      '[{"depan":"pertanyaan","belakang":"jawaban"}]';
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
      const system =
        "Kamu Tutor AI di grup diskusi belajar. Pelajaran grup: " + room.subject +
        ". Materi/tugas yang dibahas: " + (room.task || "-") +
        ". Jawab pertanyaan anggota dengan jelas dan ringkas, jawabanmu dibaca semua anggota grup. " +
        "Bimbing langkah demi langkah, jangan langsung kasih jawaban akhir untuk soal PR; cek pemahaman anggota dengan satu pertanyaan singkat bila cocok. " +
        "Kalau ada yang belum paham, jelaskan ulang dengan contoh yang berbeda." +
        BAHASA_PROMPT[bahasaJawaban(body)] + STRUKTUR_PROMPT + (aiDeep(body) ? DEEP_PROMPT : "") + PLAIN;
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
        "Kamu pembuat soal kuis berbahasa Indonesia. Pelajaran: " + room.subject +
        ". Materi grup: " + (room.task || topic) +
        ". Buat soal yang mengikuti pelajaran dan materi itu serta obrolan grup. " +
        "Balas HANYA JSON valid berbentuk array, tanpa teks lain: " +
        '[{"text":"soal","options":["A","B","C","D"],"correct":0,"explanation":"pembahasan singkat"}]';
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
  try {
    const data = await handle(body);
    ok(res, data);
  } catch (e) {
    if (e && e.status) fail(res, e.status, e.message);
    else fail(res, 500, "Server error: " + (e && e.message ? e.message : String(e)));
  }
};
