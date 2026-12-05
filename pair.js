// ============================================================
//  SHAGGY MOVIE BOT  |  DEV BY NETHUM AKASH
//  pair.js : WhatsApp bot core + web pairing router
// ============================================================
import express from 'express';
import fs from 'fs-extra';
import path from 'node:path';
import http from 'node:http';
import https from 'node:https';
import crypto from 'node:crypto';
import { pipeline } from 'node:stream/promises';
import axios from 'axios';
import pino from 'pino';
import dotenv from 'dotenv';
import * as BaileysNS from 'chama-bailez-pro';

dotenv.config();

// ------------------------------------------------------------
//  Baileys (chama-bailez-pro) bindings
// ------------------------------------------------------------
const B = { ...(typeof BaileysNS.default === 'object' ? BaileysNS.default : {}), ...BaileysNS };
const makeWASocket = BaileysNS.default?.default || BaileysNS.default || BaileysNS.makeWASocket;
const DisconnectReason = B.DisconnectReason || { loggedOut: 401, restartRequired: 515 };
const { useMultiFileAuthState, Browsers, fetchLatestBaileysVersion, downloadMediaMessage, jidNormalizedUser } = B;

// ------------------------------------------------------------
//  Config
// ------------------------------------------------------------
const BOT_NAME = 'SHAGGY MOVIE BOT';
const DEV = 'NETHUM AKASH';
const LOGO = process.env.LOGO_URL || 'https://files.catbox.moe/7f7r72.jpg';
const PREFIX = process.env.PREFIX || '.';
const OWNER_ENV = String(process.env.OWNER_NUMBER || '').split(/[,\s]+/).map(s => s.replace(/\D/g, '')).filter(Boolean);

// Movie API (set MOVIE_API_KEY in .env - do not keep keys inside code)
const API_BASE = process.env.MOVIE_API_BASE || 'https://api.chamindu.site';
const API_KEY = process.env.MOVIE_API_KEY || 'chama_api_096d233022977293f2555cf47077950d';

const SESS_DIR = path.resolve('./sessions');
const TMP_DIR = path.resolve('./temp');
const MAX_BYTES = 1.95 * 1024 * 1024 * 1024;     // WhatsApp document limit (~2GB)
const PART_SIZE = 16 * 1024 * 1024;              // parallel download chunk
const MAX_PARTS = 8;
const WAIT_TTL = 10 * 60 * 1000;

const FOOT = `\n\n> ${BOT_NAME} • DEV BY ${DEV}`;
const logger = pino({ level: 'silent' });
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';

// keep-alive pools = faster repeated API calls
const web = axios.create({
  timeout: 20000,
  headers: { 'User-Agent': UA },
  httpAgent: new http.Agent({ keepAlive: true, maxSockets: 64 }),
  httpsAgent: new https.Agent({ keepAlive: true, maxSockets: 64 }),
});

// ------------------------------------------------------------
//  Small helpers
// ------------------------------------------------------------
const sleep = ms => new Promise(r => setTimeout(r, ms));
const numOf = j => String(j || '').split('@')[0].split(':')[0];
const clip = (s, n) => { s = String(s || '').replace(/\s+/g, ' ').trim(); return s.length > n ? s.slice(0, n - 1) + '…' : s; };
const pad = n => String(n).padStart(2, '0');
const colomboTime = () => new Date().toLocaleString('en-GB', { timeZone: 'Asia/Colombo' });
const fmtBytes = b => {
  if (!b) return 'N/A';
  const u = ['B', 'KB', 'MB', 'GB']; const i = Math.min(3, Math.floor(Math.log(b) / Math.log(1024)));
  return `${(b / Math.pow(1024, i)).toFixed(i ? 2 : 0)} ${u[i]}`;
};
const fmtUptime = s => { const d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60); return `${d ? d + 'd ' : ''}${h}h ${m}m`; };

class Sem {
  constructor(n) { this.n = n; this.q = []; }
  async acquire() { if (this.n > 0) { this.n--; return; } await new Promise(r => this.q.push(r)); }
  release() { const r = this.q.shift(); if (r) r(); else this.n++; }
}
const dlSem = new Sem(Number(process.env.MAX_PARALLEL_DL) || 2);

// tiny TTL cache (search / info results) = instant repeat searches
const cache = new Map();
async function cached(key, ttl, fn) {
  const hit = cache.get(key);
  if (hit && hit.exp > Date.now()) return hit.val;
  const val = await fn();
  cache.set(key, { val, exp: Date.now() + ttl });
  if (cache.size > 400) cache.delete(cache.keys().next().value);
  return val;
}
const withTimeout = (p, ms) => Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), ms))]);

// logo is fetched once and reused
let logoBuf = null;
(async () => {
  for (let i = 0; i < 3 && !logoBuf; i++) {
    try { logoBuf = Buffer.from((await web.get(LOGO, { responseType: 'arraybuffer', timeout: 15000 })).data); }
    catch { await sleep(1500); }
  }
})();
const logoContent = () => (logoBuf ? logoBuf : { url: LOGO });

// ------------------------------------------------------------
//  Message parsing
// ------------------------------------------------------------
function unwrap(message) {
  let m = message || {};
  for (let i = 0; i < 6; i++) {
    const inner = m.ephemeralMessage?.message || m.viewOnceMessage?.message || m.viewOnceMessageV2?.message
      || m.viewOnceMessageV2Extension?.message || m.documentWithCaptionMessage?.message || m.editedMessage?.message;
    if (!inner) break;
    m = inner;
  }
  return m;
}
function parseMsg(msg) {
  const m = unwrap(msg.message);
  let text = '', ctx;
  if (m.conversation) text = m.conversation;
  else if (m.extendedTextMessage) { text = m.extendedTextMessage.text || ''; ctx = m.extendedTextMessage.contextInfo; }
  else if (m.imageMessage) { text = m.imageMessage.caption || ''; ctx = m.imageMessage.contextInfo; }
  else if (m.videoMessage) { text = m.videoMessage.caption || ''; ctx = m.videoMessage.contextInfo; }
  else if (m.documentMessage) { text = m.documentMessage.caption || ''; ctx = m.documentMessage.contextInfo; }
  return { text: String(text).trim(), stanzaId: ctx?.stanzaId, quoted: ctx?.quotedMessage, ctx, m };
}
const textOfContent = c => {
  const m = unwrap(c || {});
  return m.conversation || m.extendedTextMessage?.text || m.imageMessage?.caption || m.videoMessage?.caption || m.documentMessage?.caption || '';
};
const MEDIA_KEYS = ['imageMessage', 'videoMessage', 'audioMessage', 'documentMessage', 'stickerMessage'];

// ------------------------------------------------------------
//  Movie sources (uses the same API paths as the original bot)
// ------------------------------------------------------------
const SOURCES = {
  cinesubz:   { label: 'CineSubz',   p: 'movie/cinesubz',    cmds: ['cinesubz', 'cz'] },
  sinhalasub: { label: 'SinhalaSub', p: 'movie/sinhalasub',  cmds: ['sinhalasub', 'ss'] },
  thenkiri:   { label: 'Thenkiri',   p: 'movie/thenkiri',    cmds: ['thenkiri', 'tk'] },
  moviesublk: { label: 'MovieSubLK', p: 'movie/moviesublk',  cmds: ['moviesublk', 'msub'] },
  baiscope:   { label: 'Baiscope',   p: 'movie/baiscope',    cmds: ['baiscope', 'bs'] },
  cineru:     { label: 'CineRU',     p: 'movie/cineru',      cmds: ['cineru', 'cru'] },
  cineverse:  { label: 'CineVerse',  p: 'movies/cineverselk', cmds: ['cineverse', 'cv'] },
  lakvision:  { label: 'LakVision',  p: 'movie/lakvision',   cmds: ['lakvision', 'lv'] },
  piratelk:   { label: 'PirateLK',   p: 'movie/piratelk',    cmds: ['piratelk', 'plk'] },
};
const ALL_SOURCES = ['cinesubz', 'sinhalasub', 'thenkiri', 'moviesublk', 'baiscope', 'cineru', 'cineverse'];
const SOURCE_BY_CMD = {};
for (const [id, s] of Object.entries(SOURCES)) s.cmds.forEach(c => { SOURCE_BY_CMD[c] = id; });

async function api(p, q, timeout = 20000) {
  const r = await web.get(`${API_BASE}/api/v1/${p}`, { params: { q, api_key: API_KEY }, timeout });
  return r.data;
}
const isSeries = it => /tv|series/i.test(String(it?.type || ''));

async function searchSource(id, query) {
  const src = SOURCES[id];
  return cached(`s:${id}:${query.toLowerCase()}`, 10 * 60 * 1000, async () => {
    const d = await api(`${src.p}/search`, query, 15000);
    if (!d?.status || !Array.isArray(d.data)) return [];
    return d.data.filter(x => x?.title && x?.link).map(x => ({ ...x, site: id }));
  });
}
function interleave(lists, max) {
  const out = [], seen = new Set();
  for (let i = 0; out.length < max; i++) {
    let any = false;
    for (const l of lists) {
      if (i < l.length) {
        any = true;
        if (!seen.has(l[i].link)) { seen.add(l[i].link); out.push(l[i]); if (out.length >= max) break; }
      }
    }
    if (!any) break;
  }
  return out;
}

// ---------- link cleanup ----------
function fixUrl(u) {
  if (!u || u === '#') return '';
  let url = String(u).trim().replace(/^Https/i, 'https');
  try {
    const x = new URL(url);
    if (/pixeldrain\.com$/.test(x.hostname)) {
      const m = x.pathname.match(/\/u\/([\w-]+)/);
      if (m) return `https://pixeldrain.com/api/file/${m[1]}?download`;
    }
    if (/(drive|docs)\.google\.com$/.test(x.hostname)) {
      const m = url.match(/(?:\/d\/|[?&]id=)([\w-]+)/);
      if (m) return `https://drive.usercontent.google.com/download?id=${m[1]}&export=download&confirm=t`;
    }
    try { x.pathname = decodeURIComponent(x.pathname); } catch { /* keep */ }
    return x.toString();
  } catch { return url; }
}
function normalizeLinks(arr) {
  return (Array.isArray(arr) ? arr : [])
    .map(d => {
      const link = fixUrl(d.link || d.url || d.download);
      const tag = d.season ? `S${pad(d.season)}E${pad(d.episode || 0)} ` : '';
      return { link, quality: d.quality || d.q || 'HD', size: d.size || '', lang: d.language || '', tag };
    })
    .filter(d => d.link.startsWith('http') && !/t\.me|telegram\./i.test(d.link));
}

// ---------- remote file probe + parallel download ----------
async function probeUrl(url) {
  const r = await web.get(url, {
    headers: { Range: 'bytes=0-0' }, responseType: 'stream', timeout: 20000,
    maxRedirects: 6, validateStatus: s => s < 400,
  });
  r.data.destroy();
  const cr = r.headers['content-range'];
  const ranges = r.status === 206 && !!cr;
  const size = ranges ? Number(String(cr).split('/')[1]) : Number(r.headers['content-length']) || 0;
  const type = String(r.headers['content-type'] || '');
  const finalUrl = r.request?.res?.responseUrl || url;
  return { size, ranges, url: finalUrl, type, html: /text\/html/i.test(type) };
}

async function streamDownload(url, dest) {
  const r = await web.get(url, { responseType: 'stream', timeout: 0, maxRedirects: 6 });
  await pipeline(r.data, fs.createWriteStream(dest));
}

async function fastDownload(url, dest, info) {
  const parts = info.ranges && info.size > PART_SIZE ? Math.min(MAX_PARTS, Math.ceil(info.size / PART_SIZE)) : 1;
  if (parts <= 1) return streamDownload(url, dest);

  const fh = await fs.promises.open(dest, 'w');
  try {
    await fh.truncate(info.size);
    const chunk = Math.ceil(info.size / parts);
    await Promise.all(Array.from({ length: parts }, async (_, i) => {
      const start = i * chunk, end = Math.min(info.size - 1, start + chunk - 1);
      let pos = start;
      for (let attempt = 0; pos <= end && attempt < 4; attempt++) {
        try {
          const r = await web.get(url, {
            headers: { Range: `bytes=${pos}-${end}` }, responseType: 'stream',
            timeout: 0, maxRedirects: 6, validateStatus: s => s === 206,
          });
          for await (const buf of r.data) { await fh.write(buf, 0, buf.length, pos); pos += buf.length; }
        } catch (e) { await sleep(800 * (attempt + 1)); }
      }
      if (pos <= end) throw new Error('part download incomplete');
    }));
  } finally { await fh.close(); }
}

// ------------------------------------------------------------
//  Per-bot state
// ------------------------------------------------------------
const sessions = new Map();     // number -> ctx
const DEFAULT_SETTINGS = { ANTI_DELETE: true, ANTI_EDIT: true, STATUS_VIEW: true, STATUS_LIKE: true };
const TOGGLES = {
  antidelete: 'ANTI_DELETE', antiedit: 'ANTI_EDIT',
  autoview: 'STATUS_VIEW', statusview: 'STATUS_VIEW',
  autolike: 'STATUS_LIKE', statuslike: 'STATUS_LIKE',
};
const TOGGLE_NAMES = { ANTI_DELETE: 'antidelete', ANTI_EDIT: 'antiedit', STATUS_VIEW: 'autoview', STATUS_LIKE: 'autolike' };
const LIKE_EMOJIS = ['❤️', '🔥', '😍', '👍', '😂', '💕', '🎉', '✨'];
const botCount = () => [...sessions.values()].filter(c => c.open).length;

const sessionDir = n => path.join(SESS_DIR, `session_${n}`);
async function loadSettings(n) {
  try { return { ...DEFAULT_SETTINGS, ...(await fs.readJson(path.join(sessionDir(n), 'bot-settings.json'))) }; }
  catch { return { ...DEFAULT_SETTINGS }; }
}
const saveSettings = (n, s) => fs.writeJson(path.join(sessionDir(n), 'bot-settings.json'), s).catch(() => {});

// ------------------------------------------------------------
//  Menu
// ------------------------------------------------------------
function menuText(ctx) {
  const s = ctx.settings, on = v => (v ? '✅ ON' : '❌ OFF');
  const P = PREFIX;
  const srcLines = Object.values(SOURCES).map(x => `┃ ${P}${x.cmds[0]}  _(${x.label})_`).join('\n');
  return `╭━━━〔 🎬 *${BOT_NAME}* 🎬 〕━━━╮
┃ 👑 *Dev :* ${DEV}
┃ ⏱️ *Uptime :* ${fmtUptime(process.uptime())}
┃ 🔰 *Prefix :* ${P}
╰━━━━━━━━━━━━━━━━━━━╯

╭━━〔 🎥 *MOVIE COMMANDS* 〕
┃ ${P}movie <name>  _(all sources)_
┃ ${P}m <name>
${srcLines}
╰━━━━━━━━━━━━━━━

╭━━〔 🧰 *TOOLS* 〕
┃ ${P}menu  ${P}alive  ${P}ping
┃ ${P}vv  _(reply to view-once · owner)_
╰━━━━━━━━━━━━━━━

╭━━〔 ⚙️ *OWNER SETTINGS* 〕
┃ ${P}antidelete on/off  → ${on(s.ANTI_DELETE)}
┃ ${P}antiedit on/off  → ${on(s.ANTI_EDIT)}
┃ ${P}autoview on/off  → ${on(s.STATUS_VIEW)}
┃ ${P}autolike on/off  → ${on(s.STATUS_LIKE)}
╰━━━━━━━━━━━━━━━

💡 _Movie ekak search karala, awashya number ekata reply karanna._${FOOT}`;
}

// ------------------------------------------------------------
//  Movie flow  (search -> [episodes] -> quality -> file)
// ------------------------------------------------------------
function addWait(ctx, chat, id, stage, data) {
  ctx.waiting.set(id, { chat, stage, data, exp: Date.now() + WAIT_TTL });
  ctx.lastWait.set(chat, id);
}

async function sendRich(ctx, chat, image, caption, quoted) {
  const { sock } = ctx;
  if (image) {
    try { return await sock.sendMessage(chat, { image: typeof image === 'string' ? { url: image } : image, caption }, { quoted }); }
    catch { /* fall through to text */ }
  }
  return sock.sendMessage(chat, { text: caption }, { quoted });
}

async function cmdMovie(ctx, chat, msg, query, sourceIds) {
  const { sock } = ctx;
  if (!query) {
    return sock.sendMessage(chat, { text: `🎬 *Movie / TV nama denna!*\n\nEg: ${PREFIX}movie Avatar\n    ${PREFIX}m Vikings${FOOT}` }, { quoted: msg });
  }
  await sock.sendMessage(chat, { react: { text: '🔍', key: msg.key } }).catch(() => {});

  const settled = await Promise.allSettled(sourceIds.map(id => withTimeout(searchSource(id, query), 18000)));
  const lists = settled.map(r => (r.status === 'fulfilled' ? r.value : []));
  const results = interleave(lists, 20);

  if (!results.length) {
    await sock.sendMessage(chat, { react: { text: '❌', key: msg.key } }).catch(() => {});
    return sock.sendMessage(chat, { text: `❌ *No results* for _${query}_\n\n💡 Spelling balanna / English nama danna.${FOOT}` }, { quoted: msg });
  }

  let t = `🎬 *SEARCH RESULTS*\n🔎 _${clip(query, 40)}_  •  ${results.length} found\n\n`;
  results.forEach((it, i) => {
    t += `*${pad(i + 1)}* ➜ ${isSeries(it) ? '📺' : '🎥'} ${clip(it.title, 44)}${it.year ? ` (${it.year})` : ''}\n`;
    t += `      ↳ _${SOURCES[it.site].label}_${it.imdb ? ` • ⭐ ${it.imdb}` : ''}\n`;
  });
  t += `\n🔢 *Reply with a number*${FOOT}`;

  const sent = await sendRich(ctx, chat, results[0].image || logoContent(), t, msg);
  addWait(ctx, chat, sent.key.id, 'search', { results });
}

async function handlePick(ctx, chat, msg, w, idx) {
  const { sock } = ctx;
  const quoted = msg;
  const list = w.stage === 'search' ? w.data.results : w.stage === 'episodes' ? w.data.episodes : w.data.links;
  if (!(idx >= 0 && idx < list.length)) {
    return sock.sendMessage(chat, { text: `❌ 1 - ${list.length} athara number ekak denna.` }, { quoted });
  }
  await sock.sendMessage(chat, { react: { text: '⏳', key: msg.key } }).catch(() => {});

  try {
    // ---------- 1) a search result was chosen ----------
    if (w.stage === 'search') {
      const item = list[idx];
      const src = SOURCES[item.site];

      if (isSeries(item) && src.p.startsWith('movie/')) {
        const d = await cached(`tv:${item.link}`, 15 * 60 * 1000, () => api(`${src.p}/tv/info`, item.link));
        const info = d?.data;
        const eps = (info?.episodes || []).map((e, i) => ({
          name: e.episode_name || e.name || `Episode ${i + 1}`,
          url: e.episode_url || e.url || e.link,
        })).filter(e => e.url);
        if (eps.length) {
          let t = `📺 *${info.title || item.title}*\n⭐ ${info.rating || info.imdb || 'N/A'}  •  📅 ${info.year || 'N/A'}\n🎭 ${(info.genres || []).join(', ') || 'N/A'}\n\n*📂 EPISODES (${eps.length})*\n`;
          eps.slice(0, 80).forEach((e, i) => { t += `*${pad(i + 1)}* ➜ ${clip(e.name, 40)}\n`; });
          if (eps.length > 80) t += `_...tawath ${eps.length - 80}k thiyenawa_\n`;
          t += `\n🔢 *Episode number ekata reply karanna*${FOOT}`;
          const sent = await sendRich(ctx, chat, info.image || item.image || logoContent(), t, quoted);
          addWait(ctx, chat, sent.key.id, 'episodes', { episodes: eps, site: item.site, title: info.title || item.title, poster: info.image || item.image });
          return;
        }
      }

      const d = await cached(`i:${item.link}`, 15 * 60 * 1000, () => api(`${src.p}/infodl`, item.link));
      const info = d?.data;
      if (!info) throw new Error('Details hamu unee naha.');
      const links = normalizeLinks(info.downloads);
      if (!links.length) throw new Error('Download links hamu unee naha.');
      return showLinks(ctx, chat, quoted, {
        title: info.title || item.title, year: info.year || item.year,
        imdb: info.imdb || info.rating || item.imdb, poster: info.image || item.image,
        genres: (info.genres || info.tags || []).join?.(', ') || '', story: info.story, site: src.label,
        duration: info.duration, lang: info.language,
      }, links);
    }

    // ---------- 2) an episode was chosen ----------
    if (w.stage === 'episodes') {
      const ep = list[idx];
      const src = SOURCES[w.data.site];
      const d = await cached(`ep:${ep.url}`, 15 * 60 * 1000, () => api(`${src.p}/tv/dl`, ep.url));
      const links = normalizeLinks(d?.data);
      if (!links.length) throw new Error('Me episode ekata links hamu unee naha.');
      return showLinks(ctx, chat, quoted, { title: `${w.data.title} - ${ep.name}`, poster: w.data.poster, site: src.label }, links);
    }

    // ---------- 3) a quality was chosen -> send the file ----------
    if (w.stage === 'links') {
      return sendFile(ctx, chat, quoted, w.data.meta, list[idx]);
    }
  } catch (e) {
    await sock.sendMessage(chat, { react: { text: '❌', key: msg.key } }).catch(() => {});
    await sock.sendMessage(chat, { text: `❌ *Error:* ${clip(e.message, 200)}${FOOT}` }, { quoted });
  }
}

async function showLinks(ctx, chat, quoted, meta, links) {
  const { sock } = ctx;
  let t = `🎬 *${meta.title}*${meta.year ? ` (${meta.year})` : ''}\n`;
  if (meta.imdb) t += `⭐ *IMDb:* ${meta.imdb}\n`;
  if (meta.genres) t += `🎭 *Genres:* ${clip(meta.genres, 60)}\n`;
  if (meta.duration) t += `⏳ *Duration:* ${meta.duration}\n`;
  if (meta.lang) t += `🗣️ *Lang:* ${meta.lang}\n`;
  t += `🗿 *Source:* ${meta.site}\n`;
  if (meta.story) t += `\n📖 _${clip(meta.story, 220)}_\n`;
  t += `\n*📥 SELECT QUALITY (${links.length})*\n`;
  links.slice(0, 40).forEach((d, i) => {
    const ic = /1080|2160|4k/i.test(d.quality) ? '🔥' : /720/.test(d.quality) ? '💎' : '📱';
    t += `*${pad(i + 1)}* ➜ ${ic} ${d.tag}${d.quality}${d.size ? ` 💾 ${d.size}` : ''}\n`;
  });
  t += `\n🔢 *Reply with a number*${FOOT}`;
  const shown = links.slice(0, 40);
  const sent = await sendRich(ctx, chat, meta.poster || logoContent(), t, quoted);
  addWait(ctx, chat, sent.key.id, 'links', { meta, links: shown });
  await sock.sendMessage(chat, { react: { text: '✅', key: quoted.key } }).catch(() => {});
}

async function sendFile(ctx, chat, quoted, meta, dl) {
  const { sock } = ctx;
  const react = e => sock.sendMessage(chat, { react: { text: e, key: quoted.key } }).catch(() => {});
  const say = text => sock.sendMessage(chat, { text: text + FOOT }, { quoted });

  let probe = null;
  try { probe = await probeUrl(dl.link); } catch { /* handled below */ }
  if (!probe || probe.html) {
    await react('⚠️');
    return say(`⚠️ *Direct file ekak hamu unee naha*\n\n_Me link eka browser ekakin download karanna:_\n🔗 ${dl.link}`);
  }
  if (probe.size && probe.size > MAX_BYTES) {
    await react('⚠️');
    return say(`⚠️ *FILE TOO LARGE*\n\n📊 *Size:* ${fmtBytes(probe.size)}\n❌ *Limit:* 2 GB\n\n_Direct link eken download karanna:_\n🔗 ${dl.link}`);
  }

  const m = (probe.url.split('?')[0].match(/\.(mkv|mp4|avi|webm)$/i) || [])[1];
  const ext = (m || 'mp4').toLowerCase();
  const mime = ext === 'mkv' ? 'video/x-matroska' : ext === 'avi' ? 'video/x-msvideo' : ext === 'webm' ? 'video/webm' : 'video/mp4';
  const base = String(meta.title || 'Movie').replace(/[\\/:*?"<>|]/g, '').trim();
  const fileName = `${base}${meta.year ? ` (${meta.year})` : ''} [${dl.tag}${dl.quality}].${ext}`.replace(/\s+/g, ' ');
  const size = probe.size || 0;

  await say(`📥 *DOWNLOADING*\n\n🎬 ${clip(base, 50)}\n🎞️ ${dl.tag}${dl.quality}\n📊 ${size ? fmtBytes(size) : 'unknown size'}\n⚡ _${probe.ranges && size > PART_SIZE ? 'Turbo mode (parallel)' : 'Normal mode'}_\n\n_Poddak inna..._`);
  await react('📥');

  const tmp = path.join(TMP_DIR, `${Date.now()}_${crypto.randomBytes(3).toString('hex')}.${ext}`);
  await fs.ensureDir(TMP_DIR);
  await dlSem.acquire();
  try {
    await fastDownload(probe.url, tmp, probe);
    await react('📤');
    const real = (await fs.stat(tmp)).size;
    await sock.sendMessage(chat, {
      document: { stream: fs.createReadStream(tmp) },
      mimetype: mime,
      fileName,
      caption: `🎬 *${meta.title}*${meta.year ? ` (${meta.year})` : ''}\n🎞️ *Quality:* ${dl.tag}${dl.quality}\n📊 *Size:* ${fmtBytes(real)}\n🗿 *Source:* ${meta.site || 'N/A'}${FOOT}`,
    }, { quoted });
    await react('✅');
  } catch (e) {
    await react('❌');
    await say(`❌ *UPLOAD FAILED*\n_${clip(e.message, 150)}_\n\n🔗 *Direct link:*\n${dl.link}`);
  } finally {
    dlSem.release();
    fs.remove(tmp).catch(() => {});
  }
}

// ------------------------------------------------------------
//  Anti-delete / Anti-edit / Status / vv
// ------------------------------------------------------------
function cacheMsg(ctx, msg) {
  if (!msg.key?.id) return;
  ctx.msgs.set(`${msg.key.remoteJid}:${msg.key.id}`, { msg, text: parseMsg(msg).text, ts: Date.now() });
  if (ctx.msgs.size > 5000) { let n = 500; for (const k of ctx.msgs.keys()) { ctx.msgs.delete(k); if (--n <= 0) break; } }
}
const whoIs = (key, fallbackJid) => numOf(key?.participantAlt || key?.participant || key?.remoteJidAlt || fallbackJid);

async function onRevoke(ctx, msg, pm) {
  if (!ctx.settings.ANTI_DELETE || msg.key.fromMe) return;
  const { sock } = ctx;
  const chat = msg.key.remoteJid;
  const id = pm.key?.id;
  const hit = ctx.msgs.get(`${chat}:${id}`) || ctx.msgs.get(`${pm.key?.remoteJid}:${id}`);
  if (!hit || hit.msg.key.fromMe) return;

  const own = jidNormalizedUser(sock.user.id);
  const isGrp = chat.endsWith('@g.us');
  const inner = unwrap(hit.msg.message);
  const type = Object.keys(inner).find(k => k !== 'messageContextInfo') || 'text';
  let chatName = 'Private chat';
  if (isGrp) { try { chatName = (await sock.groupMetadata(chat)).subject; } catch { chatName = 'Group'; } }

  const head = `╭━━〔 🗑️ *ANTI DELETE* 〕━━╮
┃ 🚫 *Deleted by :* wa.me/${whoIs(msg.key, chat)}
┃ 📤 *Sent by    :* wa.me/${whoIs(hit.msg.key, chat)}${hit.msg.pushName ? ` (${hit.msg.pushName})` : ''}
┃ 💬 *Chat       :* ${chatName}
┃ 📎 *Type       :* ${type.replace('Message', '').replace('extendedText', 'text')}
┃ 🕒 *Time       :* ${colomboTime()}
╰━━━━━━━━━━━━━━━━━╯`;

  const mk = MEDIA_KEYS.find(k => inner[k]);
  if (mk && Number(inner[mk].fileLength || 0) < 40e6) {
    try {
      const buf = await downloadMediaMessage(hit.msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
      const cap = `${head}\n\n${hit.text || ''}`;
      const c = mk === 'imageMessage' ? { image: buf, caption: cap }
        : mk === 'videoMessage' ? { video: buf, caption: cap }
        : mk === 'audioMessage' ? { audio: buf, mimetype: 'audio/mp4', ptt: !!inner.audioMessage.ptt }
        : mk === 'documentMessage' ? { document: buf, mimetype: inner.documentMessage.mimetype, fileName: inner.documentMessage.fileName || 'file', caption: cap }
        : { sticker: buf };
      await sock.sendMessage(own, c);
      if (mk === 'audioMessage' || mk === 'stickerMessage') await sock.sendMessage(own, { text: head });
      return;
    } catch { /* fall back to text */ }
  }
  await sock.sendMessage(own, { text: `${head}\n\n📝 *Message:*\n${hit.text || '_(media - could not recover)_'}` });
}

async function onEdit(ctx, key, editedContent) {
  if (!ctx.settings.ANTI_EDIT || key?.fromMe) return;
  const { sock } = ctx;
  const chat = key.remoteJid, id = key.id;
  const newText = textOfContent(editedContent);
  if (!newText) return;
  const hit = ctx.msgs.get(`${chat}:${id}`);
  if (ctx.editSeen.get(id) === newText) return;          // duplicate event guard
  ctx.editSeen.set(id, newText);
  if (ctx.editSeen.size > 500) ctx.editSeen.delete(ctx.editSeen.keys().next().value);
  if (!hit || hit.msg.key.fromMe) return;

  const own = jidNormalizedUser(sock.user.id);
  const isGrp = chat.endsWith('@g.us');
  let chatName = 'Private chat';
  if (isGrp) { try { chatName = (await sock.groupMetadata(chat)).subject; } catch { chatName = 'Group'; } }
  await sock.sendMessage(own, {
    text: `╭━━〔 ✏️ *ANTI EDIT* 〕━━╮
┃ 👤 *Edited by :* wa.me/${whoIs(hit.msg.key, chat)}${hit.msg.pushName ? ` (${hit.msg.pushName})` : ''}
┃ 💬 *Chat      :* ${chatName}
┃ 🕒 *Time      :* ${colomboTime()}
╰━━━━━━━━━━━━━━━━╯

🔴 *Before:*
${hit.text || '_(empty)_'}

🟢 *After:*
${newText}${FOOT}`,
  });
  hit.text = newText;
}

async function onStatus(ctx, msg) {
  if (msg.key.fromMe) return;
  const { sock, settings } = ctx;
  const who = msg.key.participant || msg.participant;
  if (!who) return;
  if (settings.STATUS_VIEW) await sock.readMessages([msg.key]).catch(() => {});
  if (settings.STATUS_LIKE) {
    await sleep(800 + Math.random() * 1800);
    const emoji = LIKE_EMOJIS[Math.floor(Math.random() * LIKE_EMOJIS.length)];
    await sock.sendMessage('status@broadcast', { react: { text: emoji, key: msg.key } },
      { statusJidList: [who, jidNormalizedUser(sock.user.id)] }).catch(() => {});
  }
}

async function cmdVV(ctx, chat, msg, p) {
  const { sock } = ctx;
  if (!p.quoted) return sock.sendMessage(chat, { text: `👁️ View-once message ekakata *reply* karala ${PREFIX}vv kiyanna.${FOOT}` }, { quoted: msg });
  const inner = unwrap(p.quoted);
  const mk = ['imageMessage', 'videoMessage', 'audioMessage'].find(k => inner[k]);
  if (!mk) return sock.sendMessage(chat, { text: `❌ Meka image / video / audio view-once ekak neme.${FOOT}` }, { quoted: msg });
  try {
    const fake = { key: { remoteJid: chat, id: p.stanzaId, participant: p.ctx?.participant }, message: p.quoted };
    const buf = await downloadMediaMessage(fake, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
    const own = jidNormalizedUser(sock.user.id);
    const cap = `👁️ *VIEW ONCE UNLOCKED*\n${inner[mk].caption || ''}${FOOT}`;
    if (mk === 'imageMessage') await sock.sendMessage(own, { image: buf, caption: cap });
    else if (mk === 'videoMessage') await sock.sendMessage(own, { video: buf, caption: cap });
    else await sock.sendMessage(own, { audio: buf, mimetype: 'audio/mp4', ptt: !!inner.audioMessage.ptt });
    await sock.sendMessage(chat, { react: { text: '✅', key: msg.key } }).catch(() => {});
  } catch (e) {
    await sock.sendMessage(chat, { text: `❌ View-once eka ganna beri una (${clip(e.message, 80)})${FOOT}` }, { quoted: msg });
  }
}

// ------------------------------------------------------------
//  Message router
// ------------------------------------------------------------
async function onMessage(ctx, msg, type) {
  if (!msg.message) return;
  const { sock } = ctx;
  const chat = msg.key.remoteJid;
  if (!chat || chat.endsWith('@newsletter')) return;

  if (chat === 'status@broadcast') { if (type === 'notify') await onStatus(ctx, msg); return; }

  const pm = unwrap(msg.message).protocolMessage;
  if (pm) {
    if (pm.type === 0 || pm.type === 'REVOKE') await onRevoke(ctx, msg, pm);
    else if ((pm.type === 14 || pm.type === 'MESSAGE_EDIT') && pm.editedMessage) await onEdit(ctx, pm.key, pm.editedMessage);
    return;
  }

  cacheMsg(ctx, msg);

  const ts = Number(msg.messageTimestamp?.low ?? msg.messageTimestamp ?? 0);
  const age = ts ? Date.now() / 1000 - ts : 0;
  if (age > 120) return;                                          // ignore offline backlog
  if (type !== 'notify' && !(msg.key.fromMe && age < 30)) return; // own-device commands only

  const p = parseMsg(msg);
  const sender = msg.key.participantAlt || msg.key.participant || msg.key.remoteJidAlt || chat;
  const isOwner = !!msg.key.fromMe || ctx.owners.has(numOf(sender));

  // ----- number replies (search / episode / quality) -----
  let wid = null;
  if (p.stanzaId && ctx.waiting.has(p.stanzaId)) wid = p.stanzaId;
  else if (!p.stanzaId && /^\d{1,3}$/.test(p.text)) wid = ctx.lastWait.get(chat);
  if (wid) {
    const w = ctx.waiting.get(wid);
    if (w && w.exp > Date.now() && numOf(w.chat) === numOf(chat) && /^\d{1,3}$/.test(p.text)) {
      return handlePick(ctx, chat, msg, w, parseInt(p.text, 10) - 1);
    }
  }

  // ----- commands -----
  if (!p.text.startsWith(PREFIX)) return;
  const [cmdRaw, ...args] = p.text.slice(PREFIX.length).trim().split(/\s+/);
  const cmd = String(cmdRaw || '').toLowerCase();
  if (!cmd) return;

  const last = ctx.cd.get(sender) || 0;
  if (Date.now() - last < 1200) return;                           // spam guard
  ctx.cd.set(sender, Date.now());

  const reply = c => sock.sendMessage(chat, c, { quoted: msg });

  if (['menu', 'help', 'start'].includes(cmd)) return reply({ image: logoContent(), caption: menuText(ctx) }).catch(() => reply({ text: menuText(ctx) }));

  if (['alive', 'ping', 'status'].includes(cmd)) {
    const t0 = Date.now();
    const s = await reply({ text: '🏓 ...' });
    const ms = Date.now() - t0;
    return sock.sendMessage(chat, {
      edit: s.key,
      text: `✅ *${BOT_NAME} is alive!*\n\n⚡ *Speed:* ${ms} ms\n⏱️ *Uptime:* ${fmtUptime(process.uptime())}\n👑 *Dev:* ${DEV}\n\n_${PREFIX}menu kiyala type karanna_`,
    }).catch(() => {});
  }

  if (['movie', 'm', 'mv', 'film', 'tv'].includes(cmd)) return cmdMovie(ctx, chat, msg, args.join(' '), ALL_SOURCES);
  if (SOURCE_BY_CMD[cmd]) return cmdMovie(ctx, chat, msg, args.join(' '), [SOURCE_BY_CMD[cmd]]);

  if (cmd === 'vv') {
    if (!isOwner) return reply({ text: `🔒 Owner only command.${FOOT}` });
    return cmdVV(ctx, chat, msg, p);
  }

  if (TOGGLES[cmd]) {
    if (!isOwner) return reply({ text: `🔒 Owner only command.${FOOT}` });
    const key = TOGGLES[cmd];
    const a = String(args[0] || '').toLowerCase();
    if (['on', 'true', 'enable', '1'].includes(a)) ctx.settings[key] = true;
    else if (['off', 'false', 'disable', '0'].includes(a)) ctx.settings[key] = false;
    else return reply({ text: `⚙️ *${TOGGLE_NAMES[key]}* is ${ctx.settings[key] ? '✅ ON' : '❌ OFF'}\n\nUse: ${PREFIX}${TOGGLE_NAMES[key]} on/off${FOOT}` });
    await saveSettings(ctx.number, ctx.settings);
    return reply({ text: `⚙️ *${TOGGLE_NAMES[key]}* → ${ctx.settings[key] ? '✅ ON' : '❌ OFF'}${FOOT}` });
  }
}

// ------------------------------------------------------------
//  Socket lifecycle
// ------------------------------------------------------------
async function startBot(number, res = null, attempt = 0) {
  const dir = sessionDir(number);
  await fs.ensureDir(dir);

  const old = sessions.get(number);
  if (old?.sock) { try { old.sock.ev.removeAllListeners(); old.sock.end?.(undefined); } catch { /* ignore */ } }

  const { state, saveCreds } = await useMultiFileAuthState(dir);
  const wasRegistered = !!state.creds.registered;
  const { version } = await fetchLatestBaileysVersion().catch(() => ({}));

  const ctx = {
    number, sock: null, open: false, attempt,
    settings: old?.settings || await loadSettings(number),
    owners: new Set([number, ...OWNER_ENV]),
    msgs: new Map(), editSeen: new Map(), waiting: new Map(), lastWait: new Map(), cd: new Map(),
  };
  sessions.set(number, ctx);

  const sock = makeWASocket({
    auth: state,
    ...(version ? { version } : {}),
    logger,
    printQRInTerminal: false,
    browser: Browsers.macOS('Safari'),
    markOnlineOnConnect: false,          // 👈 never marks the number "online" / touches last-seen
    syncFullHistory: false,
    generateHighQualityLinkPreview: false,
    getMessage: async k => ctx.msgs.get(`${k.remoteJid}:${k.id}`)?.msg?.message,
  });
  ctx.sock = sock;

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    for (const m of messages) {
      try { await onMessage(ctx, m, type); }
      catch (e) { console.error(`[${number}] msg error:`, e?.message); }
    }
  });
  // fallback path for edits (some versions deliver them here)
  sock.ev.on('messages.update', async ups => {
    for (const u of ups) {
      const em = u.update?.message?.editedMessage?.message || u.update?.message?.protocolMessage?.editedMessage;
      if (em) await onEdit(ctx, u.key, em).catch(() => {});
    }
  });

  sock.ev.on('connection.update', async ({ connection, lastDisconnect }) => {
    if (sessions.get(number) !== ctx) return;

    if (connection === 'open') {
      ctx.open = true; ctx.attempt = 0;
      console.log(`✅ [${number}] connected`);
      await sock.sendPresenceUpdate('unavailable').catch(() => {});   // stay invisible, last-seen untouched
      if (!wasRegistered) {
        await sleep(2500);
        await sock.sendMessage(jidNormalizedUser(sock.user.id), {
          image: logoContent(),
          caption: `✅ *${BOT_NAME} CONNECTED!*\n\n👑 *Dev:* ${DEV}\n🔰 *Prefix:* ${PREFIX}\n\n_${PREFIX}menu kiyala type karanna_${FOOT}`,
        }).catch(() => {});
      }
    }

    if (connection === 'close') {
      ctx.open = false;
      const code = lastDisconnect?.error?.output?.statusCode;
      if (code === DisconnectReason.loggedOut) {
        console.log(`🚪 [${number}] logged out - session removed`);
        sessions.delete(number);
        await fs.remove(dir).catch(() => {});
        return;
      }
      const wait = code === DisconnectReason.restartRequired ? 500 : Math.min(30000, 2000 * (ctx.attempt + 1));
      console.log(`♻️ [${number}] closed (${code}) - reconnecting in ${wait}ms`);
      setTimeout(() => { if (sessions.get(number) === ctx) startBot(number, null, ctx.attempt + 1).catch(e => console.error('reconnect failed:', e?.message)); }, wait);
    }
  });

  // ----- pairing code for brand-new sessions -----
  if (!state.creds.registered && res) {
    await sleep(1500);
    try {
      const code = await sock.requestPairingCode(number);
      if (!res.headersSent) res.json({ code: String(code).match(/.{1,4}/g)?.join('-') || code });
    } catch (e) {
      console.error(`[${number}] pairing code error:`, e?.message);
      sessions.delete(number);
      try { sock.ev.removeAllListeners(); sock.end?.(undefined); } catch { /* ignore */ }
      await fs.remove(dir).catch(() => {});
      if (!res.headersSent) res.status(500).json({ error: 'Could not create a pairing code. Check the number (with country code) and try again.' });
    }
  }
  return ctx;
}

export async function autoReconnect() {
  await fs.ensureDir(SESS_DIR);
  await fs.ensureDir(TMP_DIR);
  cleanTemp(0);
  const dirs = (await fs.readdir(SESS_DIR)).filter(d => d.startsWith('session_'));
  for (const d of dirs) {
    const number = d.replace('session_', '');
    try {
      const creds = await fs.readJson(path.join(SESS_DIR, d, 'creds.json'));
      if (!creds.registered) { await fs.remove(path.join(SESS_DIR, d)); continue; }
      await startBot(number);
      await sleep(1500);
    } catch (e) { console.error(`restore ${number} failed:`, e?.message); }
  }
  console.log(`🔁 restored ${dirs.length} session(s)`);
}

async function cleanTemp(maxAge) {
  try {
    for (const f of await fs.readdir(TMP_DIR)) {
      const fp = path.join(TMP_DIR, f);
      if (Date.now() - (await fs.stat(fp)).mtimeMs > maxAge) await fs.remove(fp);
    }
  } catch { /* ignore */ }
}

// periodic housekeeping
setInterval(() => {
  const now = Date.now();
  for (const ctx of sessions.values()) {
    for (const [k, w] of ctx.waiting) if (w.exp < now) ctx.waiting.delete(k);
    for (const [k, v] of ctx.msgs) if (now - v.ts > 2 * 3600 * 1000) ctx.msgs.delete(k);
    for (const [k, t] of ctx.cd) if (now - t > 60000) ctx.cd.delete(k);
  }
  cleanTemp(3 * 3600 * 1000);
}, 60 * 1000).unref();

// ------------------------------------------------------------
//  Web pairing router  (/code)
// ------------------------------------------------------------
export const router = express.Router();
const hits = new Map();   // simple per-IP rate limit
const limited = ip => {
  const now = Date.now();
  const arr = (hits.get(ip) || []).filter(t => now - t < 10 * 60 * 1000);
  arr.push(now); hits.set(ip, arr);
  if (hits.size > 2000) hits.clear();
  return arr.length > 6;
};

router.get('/', async (req, res) => {
  const number = String(req.query.number || '').replace(/\D/g, '');
  if (number.length < 9 || number.length > 15) return res.status(400).json({ error: 'Enter a valid WhatsApp number with country code (e.g. 94771234567).' });
  if (limited(req.ip)) return res.status(429).json({ error: 'Too many attempts. Please wait a few minutes.' });

  const cur = sessions.get(number);
  if (cur?.open) return res.status(409).json({ error: 'This number is already connected to the bot.' });
  if (cur) { try { cur.sock.ev.removeAllListeners(); cur.sock.end?.(undefined); } catch { /* ignore */ } sessions.delete(number); }

  // stale, never-registered session -> start clean
  try {
    const creds = await fs.readJson(path.join(sessionDir(number), 'creds.json'));
    if (!creds.registered) await fs.remove(sessionDir(number));
  } catch { /* no session yet */ }

  try { await startBot(number, res); }
  catch (e) {
    console.error('pair error:', e?.message);
    if (!res.headersSent) res.status(500).json({ error: 'Server error. Try again in a minute.' });
  }
});

router.get('/status', (req, res) => res.set('Cache-Control', 'no-store').json({
  bot: BOT_NAME, dev: DEV, online: botCount(), uptime: Math.floor(process.uptime()),
}));

router.get('/connected', (req, res) => {
  const n = String(req.query.number || '').replace(/\D/g, '');
  res.set('Cache-Control', 'no-store').json({ connected: !!sessions.get(n)?.open });
});

export { botCount };
export default router;
