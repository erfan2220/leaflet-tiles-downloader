#!/usr/bin/env node
"use strict";

/**
 * PNG tile grabber for XYZ (Leaflet) servers — STREAMING version (low memory).
 * - Configure CONFIG below (no CLI flags).
 * - WORLD mode: downloads ALL tiles for each zoom in CONFIG.ZOOMS (⚠ huge).
 * - BBOX mode: only tiles intersecting CONFIG.BBOX.
 * - Resumes: skips files that already exist.
 * - Writes to .part then renames to avoid half-written files.
 * Requires Node 18+ (global fetch).
 */

const fs = require("node:fs/promises");
const path = require("node:path");

// =============== EDIT THESE ===============
const CONFIG = {
    // Must contain {z}/{x}/{y} and end with .png. Use a proper tile server:
    TEMPLATE: "https://tile.openstreetmap.org/{z}/{x}/{y}.png",

    MODE: "WORLD", // "WORLD" or "BBOX"

    // Used only if MODE === "BBOX"
    BBOX: { minLon: 49.80, minLat: 40.37, maxLon: 49.83, maxLat: 40.40 },

    // Zooms to download (world or bbox)
    ZOOMS: [1,2,3,4,5,6,7,8,9,10], // be careful: world at z>=11 explodes in count

    // Where to put files
    OUT_DIR: "D:/react-test/Tiles-Grabber/tiles",

    // Behavior
    CONCURRENCY: 4,        // 1..64 simultaneous HTTP requests
    RETRIES: 2,            // per tile (0..10)
    TIMEOUT_MS: 12000,     // 1s..120s
    FLIP_Y: false,         // true only for TMS (XYZ like OSM is false)
    USER_AGENT: "PNGTileGrabber/streaming/1.0 (+contact@example.com)"
};
// =========================================

const WEBMERC_MAX = 85.05112878;
const clamp = (v, lo, hi) => Math.min(Math.max(v, lo), hi);

function lon2x(lon, z) { return Math.floor(((lon + 180) / 360) * (1 << z)); }
function lat2y(lat, z) {
    const r = (lat * Math.PI) / 180, n = 1 << z;
    return Math.floor((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2 * n);
}
function tmsFlipY(y, z) { const n = 1 << z; return n - 1 - y; }

async function existsNonEmpty(p) {
    try { const st = await fs.stat(p); return st.isFile() && st.size > 0; }
    catch { return false; }
}
async function ensureDir(p) { await fs.mkdir(p, { recursive: true }); }
async function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function fetchWithTimeout(url, ms, headers) {
    const ac = new AbortController();
    const t = setTimeout(() => ac.abort(), ms);
    try { return await fetch(url, { headers, signal: ac.signal }); }
    finally { clearTimeout(t); }
}

function validTemplate(tpl) { return /\{z\}\/\{x\}\/\{y\}/.test(tpl) && tpl.endsWith(".png"); }

// bounded-concurrency queue (no big arrays kept)
async function processGrid({ z, xMin, xMax, yMin, yMax, cfg, headers, stopRef }) {
    let inFlight = new Set();       // holds Promises of active downloads
    let done = 0, failed = 0, planned = 0;

    const maxIdx = (1 << z) - 1;
    console.log(`zoom ${z}: tiles=${(xMax-xMin+1)*(yMax-yMin+1)} (x ${xMin}..${xMax}, y ${yMin}..${yMax})`);

    async function downloadOne(x, y) {
        if (stopRef.stop) return;
        const yUrl = cfg.FLIP_Y ? tmsFlipY(y, z) : y;
        const url = cfg.TEMPLATE.replace("{z}", String(z)).replace("{x}", String(x)).replace("{y}", String(yUrl));
        const filePath = path.join(cfg.OUT_DIR, String(z), String(x), `${y}.png`);
        const dir = path.dirname(filePath);
        const tmp = `${filePath}.part`;

        // resume: skip if final exists
        if (await existsNonEmpty(filePath)) { done++; return; }

        await ensureDir(dir);
        let attempt = 0;
        while (attempt <= cfg.RETRIES && !stopRef.stop) {
            attempt++;
            try {
                const res = await fetchWithTimeout(url, cfg.TIMEOUT_MS, headers);
                if (!res.ok) throw new Error(`HTTP ${res.status}`);
                const buf = Buffer.from(await res.arrayBuffer());
                if (!buf.length) throw new Error("Empty body");

                await fs.writeFile(tmp, buf);
                if (!(await existsNonEmpty(filePath))) {
                    await fs.rename(tmp, filePath).catch(async () => { await fs.rm(tmp, { force: true }).catch(()=>{}); });
                } else {
                    await fs.rm(tmp, { force: true }).catch(()=>{});
                }
                done++;
                return;
            } catch (e) {
                if (attempt > cfg.RETRIES) {
                    failed++;
                    // best-effort cleanup
                    await fs.rm(tmp, { force: true }).catch(()=>{});
                    console.error(`[fail z=${z} x=${x} y=${y}] ${String(e)}`);
                    return;
                }
                await sleep(Math.min(500 * attempt, 4000));
            }
        }
    }

    // Stream row by row, keep at most CONCURRENCY promises alive
    for (let y = yMin; y <= yMax && !stopRef.stop; y++) {
        for (let x = xMin; x <= xMax && !stopRef.stop; x++) {
            planned++;
            const p = downloadOne(x, y).finally(() => inFlight.delete(p));
            inFlight.add(p);
            if (inFlight.size >= cfg.CONCURRENCY) {
                await Promise.race(inFlight); // wait for one to finish
            }
        }
    }

    // drain the queue
    await Promise.all(inFlight);

    const pct = planned ? ((done / planned) * 100).toFixed(1) : "100.0";
    console.log(`zoom ${z} finished: planned=${planned}, done=${done}, failed=${failed} (${pct}%)`);
    return { done, failed, planned };
}

(async () => {
    if (!validTemplate(CONFIG.TEMPLATE)) {
        console.error("CONFIG.TEMPLATE must contain {z}/{x}/{y} and end with .png");
        process.exit(1);
    }

    const cfg = {
        TEMPLATE: CONFIG.TEMPLATE,
        OUT_DIR: CONFIG.OUT_DIR,
        CONCURRENCY: clamp(Math.trunc(CONFIG.CONCURRENCY) || 1, 1, 64),
        RETRIES: clamp(Math.trunc(CONFIG.RETRIES) || 0, 0, 10),
        TIMEOUT_MS: clamp(Math.trunc(CONFIG.TIMEOUT_MS) || 8000, 1000, 120000),
        FLIP_Y: !!CONFIG.FLIP_Y,
    };
    const headers = { "User-Agent": CONFIG.USER_AGENT };
    const ZOOMS = [...new Set(CONFIG.ZOOMS)].sort((a,b)=>a-b);

    console.log("Config:", { mode: CONFIG.MODE, zooms: ZOOMS, outDir: cfg.OUT_DIR, concurrency: cfg.CONCURRENCY, retries: cfg.RETRIES });

    // Graceful Ctrl+C
    const stopRef = { stop: false };
    process.on("SIGINT", () => { stopRef.stop = true; console.log("\nSIGINT received. Finishing in-flight requests…"); });

    await ensureDir(cfg.OUT_DIR);

    let grandPlanned = 0, grandDone = 0, grandFailed = 0;

    for (const z of ZOOMS) {
        if (stopRef.stop) break;

        let xMin, xMax, yMin, yMax;
        if (CONFIG.MODE === "WORLD") {
            xMin = 0; yMin = 0; xMax = (1 << z) - 1; yMax = (1 << z) - 1;
        } else if (CONFIG.MODE === "BBOX") {
            const box = {
                minLon: clamp(CONFIG.BBOX.minLon, -180, 180),
                maxLon: clamp(CONFIG.BBOX.maxLon, -180, 180),
                minLat: clamp(CONFIG.BBOX.minLat, -WEBMERC_MAX, WEBMERC_MAX),
                maxLat: clamp(CONFIG.BBOX.maxLat, -WEBMERC_MAX, WEBMERC_MAX),
            };
            xMin = lon2x(box.minLon, z); xMax = lon2x(box.maxLon, z);
            yMin = lat2y(box.maxLat, z); yMax = lat2y(box.minLat, z);
        } else {
            console.error('CONFIG.MODE must be "WORLD" or "BBOX"');
            process.exit(1);
        }

        const { planned, done, failed } = await processGrid({ z, xMin, xMax, yMin, yMax, cfg, headers, stopRef });
        grandPlanned += planned; grandDone += done; grandFailed += failed;
    }

    console.log(`\nAll done. planned=${grandPlanned}, downloaded=${grandDone - grandFailed}, failed=${grandFailed}`);
    if (stopRef.stop) console.log("Stopped early. Re-run to resume; existing files are skipped.");
})().catch(err => { console.error("Fatal error:", err); process.exit(1); });
