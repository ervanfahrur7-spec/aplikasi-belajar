// Server lokal buat tes di komputer sendiri (tidak dipakai Vercel).
// Jalankan: node server.js  lalu buka http://localhost:3000
const http = require("http");
const fs = require("fs");
const path = require("path");
const handler = require("./api/app.js");

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  if (req.url.startsWith("/api/app")) return handler(req, res);
  const file = path.join(__dirname, "index.html");
  fs.readFile(file, (err, data) => {
    if (err) { res.statusCode = 500; return res.end("index.html tidak ditemukan"); }
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.end(data);
  });
});
server.listen(PORT, () => console.log("Aplikasi Belajar lokal: http://localhost:" + PORT));
