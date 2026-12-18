const express = require("express");
const axios = require("axios");
const fs = require("fs");
const os = require("os");
const path = require("path");
const dns = require("dns").promises;
const net = require("net");
const { pipeline } = require("stream/promises");
const { Transform } = require("stream");

const app = express();
app.set("trust proxy", 1);
app.use(express.json({ limit: "20kb" }));
app.use(express.static(path.join(__dirname, "public")));

const rateBuckets = new Map();
let activeDownloads = 0;
app.use("/api/download", (req, res, next) => {
  const now = Date.now();
  const ip = req.ip || req.socket.remoteAddress || "unknown";
  const bucket = rateBuckets.get(ip) || { start: now, count: 0 };
  if (now - bucket.start > 10 * 60 * 1000) { bucket.start = now; bucket.count = 0; }
  bucket.count++;
  rateBuckets.set(ip, bucket);
  if (bucket.count > 5) return res.status(429).json({ error: "Too many requests. Please wait 10 minutes and try again." });
  if (activeDownloads >= 2) return res.status(503).json({ error: "The downloader is busy. Please try again shortly." });
  activeDownloads++;
  let released = false;
  const release = () => { if (!released) { released = true; activeDownloads = Math.max(0, activeDownloads - 1); } };
  res.once("finish", release);
  res.once("close", release);
  next();
});

app.get("/health", (_req, res) => res.status(200).json({ status: "ok" }));

function isPrivateIp(ip) {
  if (net.isIPv4(ip)) {
    const p = ip.split(".").map(Number);
    return p[0] === 10 || p[0] === 127 || p[0] === 0 ||
      (p[0] === 169 && p[1] === 254) || (p[0] === 172 && p[1] >= 16 && p[1] <= 31) ||
      (p[0] === 192 && p[1] === 168) || p[0] >= 224;
  }
  if (net.isIPv6(ip)) {
    const s = ip.toLowerCase();
    if (s.startsWith("::ffff:")) return isPrivateIp(s.slice(7));
    return s === "::1" || s === "::" || s.startsWith("fc") || s.startsWith("fd") ||
      s.startsWith("fe80:") || s.startsWith("ff") || s.startsWith("2001:db8:");
  }
  return true;
}
async function safeUrl(raw) {
  let u;
  try { u = new URL(raw); } catch { throw new Error("Please enter a valid URL."); }
  if (!["http:", "https:"].includes(u.protocol)) throw new Error("Only HTTP and HTTPS links are supported.");
  if (u.username || u.password) throw new Error("URLs containing embedded credentials are not supported.");
  let records;
  if (net.isIP(u.hostname)) {
    if (isPrivateIp(u.hostname)) throw new Error("Private/local network addresses are blocked.");
    records = [{ address: u.hostname }];
  } else {
    records = await dns.lookup(u.hostname, { all: true });
    if (!records.length || records.some(r => isPrivateIp(r.address))) throw new Error("This host resolves to a private or restricted network address.");
  }
  return { url: u.toString(), address: records[0].address };
}
function byteLimit(maxBytes) {
  let seen = 0;
  return new Transform({
    transform(chunk, _encoding, callback) {
      seen += chunk.length;
      if (seen > maxBytes) return callback(new Error("The source file exceeds the 512 MB demo limit."));
      callback(null, chunk);
    }
  });
}
function filenameFrom(url, disposition) {
  const m = disposition && disposition.match(/filename\*?=(?:UTF-8''|")?([^";]+)/i);
  let name = m ? decodeURIComponent(m[1].replace(/"/g, "")) : path.basename(new URL(url).pathname) || "download";
  return name.replace(/[\\/:*?"<>|]/g, "_").slice(0, 180) || "download";
}
async function request(url, method, headers = {}) {
  let current = typeof url === "string" ? await safeUrl(url) : url;
  for (let i = 0; i < 6; i++) {
    const r = await axios({ url: current.url, method, headers, responseType: method === "GET" ? "stream" : "json",
      timeout: 10 * 60 * 1000, maxContentLength: 512 * 1024 * 1024, maxRedirects: 0,
      lookup: (_hostname, _options, callback) => callback(null, current.address, net.isIP(current.address)),
      validateStatus: s => (s >= 200 && s < 300) || [301,302,303,307,308].includes(s) });
    if ([301,302,303,307,308].includes(r.status)) {
      if (r.data && r.data.destroy) r.data.destroy();
      const loc = r.headers.location;
      if (!loc) throw new Error("Source returned an invalid redirect.");
      current = await safeUrl(new URL(loc, current.url).toString());
      continue;
    }
    return { response: r, finalUrl: current.url };
  }
  throw new Error("Too many redirects.");
}
app.post("/api/download", async (req, res) => {
  let url;
  try { url = await safeUrl(req.body.url || ""); }
  catch (e) { return res.status(400).json({ error: e.message }); }
  const id = `${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const dir = path.join(os.tmpdir(), "ultra-fast-downloader", id);
  fs.mkdirSync(dir, { recursive: true });
  try {
    let head;
    try { head = await request(url, "HEAD"); } catch { head = null; }
    const headers = head ? head.response.headers : {};
    const total = Number(headers["content-length"] || 0);
    const ranges = String(headers["accept-ranges"] || "").toLowerCase().includes("bytes");
    const name = filenameFrom(head ? head.finalUrl : url.url, headers["content-disposition"]);
    const type = headers["content-type"] || "application/octet-stream";
    const requested = Math.max(1, Math.min(16, Number(req.body.connections) || 8));
    const output = path.join(dir, "complete");
    if (ranges && total > 0 && total <= 512 * 1024 * 1024 && requested > 1) {
      const count = Math.min(requested, Math.max(1, Math.ceil(total / (2 * 1024 * 1024))));
      const chunkSize = Math.ceil(total / count);
      const tasks = [];
      for (let i = 0; i < count; i++) {
        const start = i * chunkSize, end = Math.min(total - 1, start + chunkSize - 1);
        const part = path.join(dir, `part-${i}`);
        tasks.push((async () => {
          const got = await request(head.finalUrl, "GET", { Range: `bytes=${start}-${end}` });
          if (got.response.status !== 206) {
            if (got.response.data.destroy) got.response.data.destroy();
            throw new Error("The source did not honor byte-range requests.");
          }
          await pipeline(got.response.data, byteLimit(end - start + 1), fs.createWriteStream(part));
        })());
      }
      await Promise.all(tasks);
      const out = fs.createWriteStream(output);
      for (let i = 0; i < count; i++) {
        await new Promise((resolve, reject) => {
          const input = fs.createReadStream(path.join(dir, `part-${i}`));
          input.on("error", reject); input.on("end", resolve); input.pipe(out, { end: false });
        });
      }
      await new Promise((resolve, reject) => { out.on("error", reject); out.end(resolve); });
    } else {
      const got = await request(url, "GET");
      await pipeline(got.response.data, byteLimit(512 * 1024 * 1024), fs.createWriteStream(output));
    }
    const stat = fs.statSync(output);
    if (stat.size > 512 * 1024 * 1024) throw new Error("This hosted demo supports files up to 512 MB.");
    res.setHeader("Content-Type", type);
    res.setHeader("Content-Disposition", `attachment; filename="${name}"`);
    res.setHeader("Content-Length", stat.size);
    await pipeline(fs.createReadStream(output), res);
  } catch (e) {
    if (!res.headersSent) res.status(502).json({ error: e.message || "Download failed. The source may block direct downloads or require login." });
    else res.destroy(e);
  } finally {
    setTimeout(() => fs.rm(dir, { recursive: true, force: true }, () => {}), 60_000);
  }
});
function start(port = process.env.PORT || 3000, host = process.env.HOST || "0.0.0.0") {
  return new Promise(resolve => { const server = app.listen(port, host, () => resolve(server)); });
}
if (require.main === module) start().then(s => console.log(`Server listening on ${s.address().address}:${s.address().port}`));
module.exports = { start };
