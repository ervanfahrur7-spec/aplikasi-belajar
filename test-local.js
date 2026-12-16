// Tes lokal: node test-local.js
// Menjalankan server lokal (penyimpanan memori, tanpa kunci Groq) dan menguji alur utama.
const { spawn } = require("child_process");

const PORT = 3456;
const BASE = "http://localhost:" + PORT;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let failures = 0;
function check(name, cond, extra) {
  console.log((cond ? "LOLOS " : "GAGAL ") + name + (extra ? " - " + extra : ""));
  if (!cond) failures++;
}
async function api(action, data) {
  const res = await fetch(BASE + "/api/app", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(Object.assign({ action }, data || {})),
  });
  return res.json();
}

(async () => {
  const env = Object.assign({}, process.env, { PORT: String(PORT), QUIZ_REVEAL_PAUSE_SEC: "2" });
  delete env.GROQ_API_KEY; delete env.UPSTASH_REDIS_REST_URL; delete env.UPSTASH_REDIS_REST_TOKEN;
  const server = spawn("node", ["server.js"], { env, stdio: "ignore" });
  try {
    await sleep(800);
    const home = await (await fetch(BASE + "/")).text();
    check("halaman utama termuat", home.includes("Aplikasi Belajar") && home.includes("Diskusi temen"));

    const cfg = await api("config");
    check("config: fallback memori + AI belum aktif terdeteksi", cfg.storage === "memory" && cfg.aiConfigured === false);

    const tutor = await api("tutor", { message: "Jelaskan fotosintesis", subject: "IPA", level: "SMA", mode: "jelaskan" });
    check("tutor tanpa kunci memberi pesan jelas", !tutor.ok && /GROQ_API_KEY/.test(tutor.error));

    const created = await api("createRoom", { displayName: "Ervan", name: "Belajar IPA", subject: "IPA", task: "Fotosintesis" });
    check("buat ruang + kode 6 karakter", created.ok && created.code.length === 6, created.code);
    const code = created.code, host = created.pid;

    const joined = await api("joinRoom", { code, displayName: "Teman" });
    check("anggota kedua gabung pakai kode", joined.ok && joined.pid !== host);
    const guest = joined.pid;

    await api("sendMessage", { code, pid: host, text: "Halo, mulai belajar yuk" });
    await api("sendMessage", { code, pid: guest, text: "Siap!" });
    let state = await api("getRoom", { code, pid: guest });
    check("chat grup terbaca anggota lain", state.messages.some((m) => m.text.includes("mulai belajar")));
    check("daftar anggota 2 orang", state.participants.length === 2);

    const quiz = await api("createQuiz", {
      code, pid: host, source: "custom", mode: "live", timerSec: 3,
      questions: [
        { text: "Fotosintesis menghasilkan gas apa?", options: ["Karbon dioksida", "Oksigen", "Nitrogen", "Hidrogen"], correct: 1, explanation: "Tumbuhan melepas oksigen." },
        { text: "Organel tempat fotosintesis?", options: ["Mitokondria", "Ribosom", "Kloroplas", "Nukleus"], correct: 2, explanation: "Di kloroplas." },
      ],
    });
    check("buat kuis custom Live", quiz.ok);
    state = await api("getRoom", { code, pid: guest });
    check("lobi kuis tampil, kunci tidak bocor", state.quiz.phase === "lobby" && !state.quiz.question);
    check("pelajaran kuis mengikuti grup (IPA)", state.quiz.subject === "IPA");

    await api("startQuiz", { code, pid: host });
    const ans1 = await api("answerQuiz", { code, pid: guest, qIndex: 0, choice: 1 });
    const ans2 = await api("answerQuiz", { code, pid: host, qIndex: 0, choice: 0 });
    check("dua anggota jawab soal 1", ans1.ok && ans2.ok);
    state = await api("getRoom", { code, pid: guest });
    check("semua sudah jawab tapi tetap tunggu timer", state.quiz.phase === "question" && state.quiz.question.correct === null);

    await sleep(3400);
    state = await api("getRoom", { code, pid: guest });
    check("timer habis -> jawaban dibuka", state.quiz.phase === "reveal" && state.quiz.question.correct === 1);
    const guestRow = state.quiz.leaderboard.find((r) => r.pid === guest);
    check("peringkat + poin tampil saat jawaban dibuka", guestRow && guestRow.rank === 1 && guestRow.total > 500 && guestRow.lastPoints > 500,
      guestRow ? "poin " + guestRow.total : "");

    await sleep(2400);
    state = await api("getRoom", { code, pid: host });
    check("soal berikutnya otomatis ganti", state.quiz.phase === "question" && state.quiz.current === 1);
    await api("answerQuiz", { code, pid: guest, qIndex: 1, choice: 2 });
    await sleep(3400);
    state = await api("getRoom", { code, pid: host });
    check("soal terakhir -> reveal", state.quiz.phase === "reveal");
    await sleep(2400);
    state = await api("getRoom", { code, pid: host });
    check("kuis selesai -> podium/pemenang diumumkan di chat",
      state.quiz.phase === "finished" && state.messages.some((m) => /Juara 1: Teman/.test(m.text)));

    // mode Santai
    const santai = await api("createQuiz", {
      code, pid: guest, source: "custom", mode: "santai",
      questions: [{ text: "2+2?", options: ["3", "4", "5", "6"], correct: 1, explanation: "" }],
    });
    check("buat kuis Santai", santai.ok);
    await api("answerQuiz", { code, pid: host, qIndex: 0, choice: 1 });
    state = await api("getRoom", { code, pid: host });
    check("santai: jawaban benar 100 poin + kunci tampil setelah jawab",
      state.quiz.questions[0].correct === 1 &&
      state.quiz.leaderboard.find((r) => r.pid === host).total === 100);
    const closed = await api("closeQuiz", { code, pid: guest });
    check("tutup kuis santai", closed.ok);

    // signaling telpon (tanpa perangkat asli)
    await api("setCall", { code, pid: host, inCall: true, muted: true, voiceMode: "Robot" });
    await api("sendSignal", { code, pid: host, to: guest, data: { type: "offer", sdp: "tes" } });
    const sig = await api("pollSignals", { code, pid: guest });
    check("signaling telpon terkirim ke peserta tujuan", sig.signals.length === 1 && sig.signals[0].from === host);

    console.log(failures ? "\n" + failures + " tes GAGAL" : "\nSemua tes lolos.");
    process.exitCode = failures ? 1 : 0;
  } finally {
    server.kill();
  }
})();
