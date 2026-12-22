import express from 'express';
import path from 'path';
import fs from 'fs';
import crypto from 'crypto';
import { fileURLToPath } from 'url';
import { initializeApp } from 'firebase/app';
import {
  getFirestore,
  doc,
  getDoc,
  setDoc,
  getDocs,
  collection,
  deleteDoc,
  query,
  where,
  updateDoc,
  limit,
  setLogLevel
} from 'firebase/firestore';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Read Firebase config
const firebaseConfigRaw = fs.readFileSync(path.join(__dirname, 'firebase-applet-config.json'), 'utf-8');
const firebaseConfig = JSON.parse(firebaseConfigRaw);

// Suppress internal @firebase/firestore stderr noise when quota fallback is active
try { setLogLevel('silent'); } catch (e) {}

// Initialize Firebase
const firebaseApp = initializeApp(firebaseConfig);
const db = getFirestore(firebaseApp, firebaseConfig.firestoreDatabaseId || '(default)');

// Google Spreadsheet Web App URL for live synchronization
const GAS_WEBAPP_URL = 'https://script.google.com/macros/s/AKfycbz_20iWlLdSBxGhuZ71F27zWi9jB7dSd0803FVA1Wsw6685O9af7iriwL2b9lsSXvXkJQ/exec';

// ============================================================================
// 🛡️ Firestore Quota Exceeded Circuit Breaker + Timeout + Local Cache Fallback
// ============================================================================
const SERVER_CACHE_FILE = '/tmp/fcseoul_server_cache.json';
const SEED_CACHE_FILE = path.join(__dirname, 'server_seed_cache.json');
const UPLOADS_DB_DIR = path.join(__dirname, 'uploads_db');
try {
  if (!fs.existsSync(UPLOADS_DB_DIR)) fs.mkdirSync(UPLOADS_DB_DIR, { recursive: true });
} catch (e) {}

const CIRCUIT_COOLDOWN_MS = 120 * 1000; // 120 seconds cooldown when quota exceeded
const FIRESTORE_OP_TIMEOUT_MS = 2800; // Fast 2.8s timeout to prevent infinite hang

const circuitBreaker = {
  isOpen: false,
  openedAt: 0,
  reason: '',
  check() {
    if (!this.isOpen) return false;
    if (Date.now() - this.openedAt > CIRCUIT_COOLDOWN_MS) {
      this.isOpen = false;
      this.reason = '';
      return false;
    }
    return true;
  },
  trip(err) {
    const msg = String(err?.message || err?.code || err || '');
    this.isOpen = true;
    this.openedAt = Date.now();
    this.reason = msg;
    console.warn(`[CircuitBreaker] OPENED for ${CIRCUIT_COOLDOWN_MS / 1000}s due to: ${msg}`);
  }
};

function isQuotaOrTimeoutError(err) {
  if (!err) return false;
  const code = String(err.code || '').toLowerCase();
  const msg = String(err.message || err || '').toLowerCase();
  return (
    code.includes('resource-exhausted') ||
    code.includes('unavailable') ||
    code.includes('deadline-exceeded') ||
    msg.includes('quota exceeded') ||
    msg.includes('resource-exhausted') ||
    msg.includes('firestore_timeout') ||
    msg.includes('시간 초과') ||
    msg.includes('backoff')
  );
}

function fsOp(promise, timeoutMs = FIRESTORE_OP_TIMEOUT_MS) {
  if (circuitBreaker.check()) {
    return Promise.reject(new Error('FIRESTORE_CIRCUIT_OPEN: Dedicated Server DB active'));
  }
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      const err = new Error('FIRESTORE_TIMEOUT: Operation timed out');
      err.code = 'resource-exhausted';
      circuitBreaker.trip(err);
      reject(err);
    }, timeoutMs);

    promise
      .then((res) => {
        clearTimeout(timer);
        resolve(res);
      })
      .catch((err) => {
        clearTimeout(timer);
        if (isQuotaOrTimeoutError(err)) {
          circuitBreaker.trip(err);
        }
        reject(err);
      });
  });
}

// Persistent Server DB Engine (In-Memory + Disk Seed Cache + uploads_db)
const serverCache = {
  users: {},
  entries: {},
  diaries: {},
  matchEvaluations: {},
  bugReports: {},
  files: {},
  lastGetAllAt: 0,
  lastListUsersAt: 0,
  gasSeeded: false
};

function sanitizeFileId(fileId) {
  return String(fileId || '').replace(/[^a-zA-Z0-9_.-]/g, '_');
}

function getSavedFileFromDisk(fileId) {
  if (!fileId) return null;
  if (serverCache.files[fileId]) return serverCache.files[fileId];
  const safeId = sanitizeFileId(fileId);
  const filePath = path.join(UPLOADS_DB_DIR, `${safeId}.json`);
  try {
    if (fs.existsSync(filePath)) {
      const parsed = JSON.parse(fs.readFileSync(filePath, 'utf-8'));
      serverCache.files[fileId] = parsed;
      return parsed;
    }
  } catch (e) {
    console.warn('[UploadsDB] Failed reading file:', fileId, e.message);
  }
  return null;
}

function saveUploadedFileToDisk(fileId, fileRecord) {
  if (!fileId || !fileRecord) return;
  serverCache.files[fileId] = fileRecord;
  try {
    if (!fs.existsSync(UPLOADS_DB_DIR)) fs.mkdirSync(UPLOADS_DB_DIR, { recursive: true });
    const safeId = sanitizeFileId(fileId);
    fs.writeFileSync(path.join(UPLOADS_DB_DIR, `${safeId}.json`), JSON.stringify(fileRecord), 'utf-8');
  } catch (e) {
    console.warn('[UploadsDB] Failed writing file:', fileId, e.message);
  }
}

function extractDataUrlToApiFile(value, prefix = 'img') {
  if (!value || typeof value !== 'string' || !value.startsWith('data:')) return value;
  const fileId = `${prefix}_${Date.now()}_${Math.random().toString(36).substring(2, 8)}`;
  const mimeMatch = value.match(/^data:([^;]+);/);
  const mimeType = mimeMatch ? mimeMatch[1] : 'image/jpeg';
  const fileRecord = {
    fileId,
    filename: `${fileId}.${mimeType.includes('png') ? 'png' : 'jpg'}`,
    mimeType,
    data: value,
    createdAt: new Date().toISOString()
  };
  saveUploadedFileToDisk(fileId, fileRecord);
  mirrorWriteToFirestore(setDoc(doc(db, 'files', fileId), fileRecord));
  return `/api/files/${fileId}`;
}

function mirrorWriteToFirestore(opPromise) {
  if (circuitBreaker.check()) {
    if (opPromise && typeof opPromise.catch === 'function') opPromise.catch(() => {});
    return;
  }
  fsOp(opPromise, 3000).catch(() => {});
}

function loadServerCacheFromDisk() {
  for (const filePath of [SEED_CACHE_FILE, SERVER_CACHE_FILE]) {
    try {
      if (fs.existsSync(filePath)) {
        const raw = fs.readFileSync(filePath, 'utf-8');
        const parsed = JSON.parse(raw);
        if (parsed && typeof parsed === 'object') {
          if (parsed.users) serverCache.users = { ...serverCache.users, ...parsed.users };
          if (parsed.entries) serverCache.entries = { ...serverCache.entries, ...parsed.entries };
          if (parsed.diaries) serverCache.diaries = { ...serverCache.diaries, ...parsed.diaries };
          if (parsed.matchEvaluations) serverCache.matchEvaluations = { ...serverCache.matchEvaluations, ...parsed.matchEvaluations };
          if (parsed.bugReports) serverCache.bugReports = { ...serverCache.bugReports, ...parsed.bugReports };
        }
      }
    } catch (e) {
      console.warn('[ServerCache] Failed to load disk cache:', e.message);
    }
  }
  // Ensure any lingering data: URIs in diaries are extracted to uploads_db
  let extracted = false;
  Object.values(serverCache.diaries).forEach(d => {
    if (d && d.photoUrl && typeof d.photoUrl === 'string' && d.photoUrl.startsWith('data:')) {
      const fid = 'diary_img_' + sanitizeFileId(d.diaryId || Date.now());
      saveUploadedFileToDisk(fid, {
        fileId: fid,
        filename: `${fid}.jpg`,
        mimeType: 'image/jpeg',
        data: d.photoUrl,
        createdAt: d.createdAt || new Date().toISOString()
      });
      d.photoUrl = `/api/files/${fid}`;
      extracted = true;
    }
  });
  if (extracted) persistServerCacheToDisk();
}

let saveCacheTimer = null;
function persistServerCacheToDisk() {
  if (saveCacheTimer) clearTimeout(saveCacheTimer);
  saveCacheTimer = setTimeout(() => {
    try {
      const payload = {
        users: serverCache.users,
        entries: serverCache.entries,
        diaries: serverCache.diaries,
        matchEvaluations: serverCache.matchEvaluations,
        bugReports: serverCache.bugReports,
        savedAt: new Date().toISOString()
      };
      const serialized = JSON.stringify(payload);
      fs.writeFileSync(SERVER_CACHE_FILE, serialized, 'utf-8');
      fs.writeFileSync(SEED_CACHE_FILE, serialized, 'utf-8');
    } catch (e) {
      console.warn('[ServerCache] Failed to write disk cache:', e.message);
    }
  }, 300);
}
loadServerCacheFromDisk();

let gasSeedPromise = null;
async function ensureServerCacheSeeded() {
  const hasUsers = Object.keys(serverCache.users).length > 0;
  const hasDiaries = Object.keys(serverCache.diaries).length > 0;
  if (hasUsers && hasDiaries && serverCache.gasSeeded) return;
  if (gasSeedPromise) return gasSeedPromise;
  gasSeedPromise = (async () => {
    try {
      if (!hasUsers || Object.keys(serverCache.entries).length === 0) {
        const controller = new AbortController();
        const tid = setTimeout(() => controller.abort(), 6000);
        const gasRes = await fetch(GAS_WEBAPP_URL, {
          method: 'POST',
          headers: { 'Content-Type': 'text/plain;charset=utf-8' },
          body: JSON.stringify({ action: 'getAllData', requesterId: 'admin' }),
          signal: controller.signal
        });
        clearTimeout(tid);
        const gasData = await gasRes.json();
        if (gasData && gasData.ok) {
          if (Array.isArray(gasData.users)) {
            gasData.users.forEach(u => {
              if (u && u.id) {
                serverCache.users[String(u.id)] = {
                  id: String(u.id),
                  pw: u.pw || '',
                  name: u.name || String(u.id),
                  role: u.role || 'player',
                  photo: u.photo || '',
                  granted: u.granted !== false,
                  isAdmin: u.isAdmin === true,
                  isSynced: !!u.pw
                };
              }
            });
          }
          if (Array.isArray(gasData.entries)) {
            gasData.entries.forEach(e => {
              if (e) {
                const eid = e.entryId || `entry_${e.playerId}_${e.type}_${formatDateKST(e.weekStartDate)}`;
                e.entryId = eid;
                if (e.weekStartDate) e.weekStartDate = formatDateKST(e.weekStartDate);
                serverCache.entries[eid] = e;
              }
            });
          }
        }
      }

      // 포토 일지(diaries)도 함께 병렬로 시딩하여 대시보드 및 일지 화면에서 즉시 복구되도록 보장
      if (Object.keys(serverCache.diaries).length === 0 && Object.keys(serverCache.users).length > 0) {
        const players = Object.values(serverCache.users).filter(u => u && u.role === 'player');
        await Promise.all(players.map(async (u) => {
          try {
            const ctrl = new AbortController();
            const t = setTimeout(() => ctrl.abort(), 5000);
            const dRes = await fetch(GAS_WEBAPP_URL, {
              method: 'POST',
              headers: { 'Content-Type': 'text/plain;charset=utf-8' },
              body: JSON.stringify({ action: 'listDiary', playerId: String(u.id) }),
              signal: ctrl.signal
            });
            clearTimeout(t);
            const dData = await dRes.json();
            if (dData && dData.ok && Array.isArray(dData.diary)) {
              dData.diary.forEach((d, idx) => {
                if (d) {
                  const cleanDate = formatDateKST(d.date);
                  const diaryId = d.diaryId || `diary_${u.id}_${cleanDate}_${idx}`;
                  serverCache.diaries[diaryId] = {
                    ...d,
                    diaryId,
                    playerId: String(u.id),
                    playerName: d.playerName || u.name || String(u.id),
                    date: cleanDate
                  };
                }
              });
            }
          } catch (de) {}
        }));
      }

      serverCache.gasSeeded = true;
      persistServerCacheToDisk();
      console.log(`[ServerCache] Seeded fallback cache (users: ${Object.keys(serverCache.users).length}, entries: ${Object.keys(serverCache.entries).length}, diaries: ${Object.keys(serverCache.diaries).length}).`);
    } catch (e) {
      console.warn('[ServerCache] GAS seed skipped:', e.message);
    } finally {
      gasSeedPromise = null;
    }
  })();
  return gasSeedPromise;
}

// KST (Asia/Seoul, UTC+9) date formatter to prevent 1-day lag from UTC timestamps
function formatDateKST(isoString) {
  if (!isoString) return '';
  if (isoString instanceof Date) {
    return new Intl.DateTimeFormat('en-CA', {
      timeZone: 'Asia/Seoul',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit'
    }).format(isoString);
  }
  if (typeof isoString !== 'string') return String(isoString);
  if (isoString.includes('T')) {
    try {
      const d = new Date(isoString);
      if (!isNaN(d.getTime())) {
        return new Intl.DateTimeFormat('en-CA', {
          timeZone: 'Asia/Seoul',
          year: 'numeric',
          month: '2-digit',
          day: '2-digit'
        }).format(d);
      }
    } catch (e) {}
    return isoString.split('T')[0];
  }
  return isoString;
}

const app = express();
const PORT = 3000;

// High limit for photos / videos in base64
app.use(express.json({ limit: '60mb' }));
app.use(express.urlencoded({ extended: true, limit: '60mb' }));

// CORS and Cache-Control headers for all API routes (reflect trusted origins)
app.use('/api', (req, res, next) => {
  const origin = req.headers.origin;
  if (origin && /^https?:\/\/(localhost(:\d+)?|127\.0\.0\.1(:\d+)?|[^/]+\.run\.app)$/i.test(origin)) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Vary', 'Origin');
  }
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With, X-PDP-Session');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  if (req.method === 'OPTIONS') {
    return res.sendStatus(200);
  }
  next();
});

// Dynamic Update Manifest (auto-synced with index.html UPDATES + file mtime)
let cachedManifest = null;
let cachedIndexMtime = 0;
function getServerUpdateManifest() {
  const indexPath = path.join(__dirname, 'index.html');
  try {
    const stat = fs.statSync(indexPath);
    if (cachedManifest && stat.mtimeMs === cachedIndexMtime) {
      return cachedManifest;
    }
    const html = fs.readFileSync(indexPath, 'utf-8');
    const match = html.match(/const UPDATES = (\[[\s\S]*?\n\]);/);
    let updates = [];
    if (match && match[1]) {
      updates = Function('"use strict"; return (' + match[1] + ');')();
    }
    const latestUpdate = Array.isArray(updates) && updates.length > 0 ? updates[0] : {
      id: 'v2.1.0',
      date: formatDateKST(new Date()),
      changes: ['최신 시스템 업데이트 적용']
    };
    cachedIndexMtime = stat.mtimeMs;
    cachedManifest = {
      appVersion: latestUpdate.id,
      buildTime: Math.round(stat.mtimeMs),
      latestUpdate,
      updates: Array.isArray(updates) ? updates : [latestUpdate]
    };
    return cachedManifest;
  } catch (e) {
    return {
      appVersion: 'v2.1.0',
      buildTime: Date.now(),
      latestUpdate: { id: 'v2.1.0', date: formatDateKST(new Date()), changes: ['최신 시스템 업데이트 적용'] },
      updates: []
    };
  }
}

// Health check & Update Manifest endpoints for /api, /api/pdp, /api/updates
app.get('/api', (req, res) => {
  const manifest = getServerUpdateManifest();
  res.json({
    ok: true,
    status: 'online',
    engine: 'pdp-server-db',
    unlimited: true,
    appVersion: manifest.appVersion,
    buildTime: manifest.buildTime,
    latestUpdate: manifest.latestUpdate,
    stats: {
      users: Object.keys(serverCache.users).length,
      entries: Object.keys(serverCache.entries).length,
      diaries: Object.keys(serverCache.diaries).length,
      matchEvaluations: Object.keys(serverCache.matchEvaluations).length
    },
    time: new Date().toISOString()
  });
});

app.get('/api/pdp', (req, res) => {
  const manifest = getServerUpdateManifest();
  res.json({
    ok: true,
    status: 'online',
    engine: 'pdp-server-db',
    unlimited: true,
    appVersion: manifest.appVersion,
    buildTime: manifest.buildTime,
    latestUpdate: manifest.latestUpdate,
    stats: {
      users: Object.keys(serverCache.users).length,
      entries: Object.keys(serverCache.entries).length,
      diaries: Object.keys(serverCache.diaries).length,
      matchEvaluations: Object.keys(serverCache.matchEvaluations).length
    },
    time: new Date().toISOString()
  });
});

app.get('/api/updates', (req, res) => {
  const manifest = getServerUpdateManifest();
  res.json({
    ok: true,
    ...manifest,
    time: new Date().toISOString()
  });
});

// Static file serving
app.use(express.static(__dirname, {
  setHeaders: (res, path) => {
    if (path.endsWith('.html')) {
      res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
      res.setHeader('Pragma', 'no-cache');
      res.setHeader('Expires', '0');
    }
  }
}));

// Verify Firestore database connection & pre-warm cache on startup
async function initDatabase() {
  try {
    console.log('[PDP-ServerDB] Dedicated Server DB ready:', {
      users: Object.keys(serverCache.users).length,
      entries: Object.keys(serverCache.entries).length,
      diaries: Object.keys(serverCache.diaries).length,
      matches: Object.keys(serverCache.matchEvaluations).length
    });
    await ensureServerCacheSeeded();
  } catch (err) {
    console.warn('[Firebase] Database connection notice:', err.message);
  }
}
initDatabase().catch(err => console.warn('[Firebase init warning]', err));

// File retrieval endpoint for uploaded photos / videos (Disk uploads_db FIRST -> Firestore fallback)
app.get('/api/files/:id', async (req, res) => {
  const fileId = req.params.id;
  const sendFileData = (data) => {
    if (data && data.data && data.data.startsWith('data:')) {
      const parts = data.data.split(',');
      const meta = parts[0];
      const base64Data = parts[1];
      const mime = meta.match(/:(.*?);/)?.[1] || data.mimeType || 'application/octet-stream';
      const imgBuffer = Buffer.from(base64Data, 'base64');
      res.setHeader('Content-Type', mime);
      res.setHeader('Cache-Control', 'public, max-age=604800');
      res.setHeader('Access-Control-Allow-Origin', '*');
      return res.send(imgBuffer);
    }
    return res.status(400).send('Invalid file format');
  };

  const cachedFile = getSavedFileFromDisk(fileId);
  if (cachedFile) {
    return sendFileData(cachedFile);
  }

  try {
    const fileDoc = await fsOp(getDoc(doc(db, 'files', fileId)));
    if (!fileDoc.exists()) {
      return res.status(404).send('File not found');
    }
    const data = fileDoc.data();
    saveUploadedFileToDisk(fileId, data);
    return sendFileData(data);
  } catch (err) {
    const retryDisk = getSavedFileFromDisk(fileId);
    if (retryDisk) return sendFileData(retryDisk);
    return res.status(404).send('File unavailable');
  }
});

// Google Drive image proxy + permanent disk cache (/api/drive-img/:id)
// Ensures every coach & player PC/mobile loads Drive photos cleanly without Google cookie/rate-limit failures
app.get('/api/drive-img/:id', async (req, res) => {
  const rawId = String(req.params.id || '').trim();
  if (!rawId || rawId.length > 200) return res.status(400).send('Invalid ID');

  const safeId = sanitizeFileId(rawId);
  const binPath = path.join(UPLOADS_DB_DIR, `gdrive_${safeId}.bin`);
  const metaPath = path.join(UPLOADS_DB_DIR, `gdrive_${safeId}.meta.json`);

  try {
    if (fs.existsSync(binPath) && fs.existsSync(metaPath)) {
      const meta = JSON.parse(fs.readFileSync(metaPath, 'utf-8'));
      const buf = fs.readFileSync(binPath);
      if (buf && buf.length > 0) {
        res.setHeader('Content-Type', meta.contentType || 'image/jpeg');
        res.setHeader('Cache-Control', 'public, max-age=604800');
        res.setHeader('Access-Control-Allow-Origin', '*');
        return res.send(buf);
      }
    }
  } catch (e) {}

  const candidateUrls = [
    `https://drive.google.com/thumbnail?id=${encodeURIComponent(rawId)}&sz=w1200`,
    `https://lh3.googleusercontent.com/d/${encodeURIComponent(rawId)}=s1200`,
    `https://drive.google.com/uc?export=view&id=${encodeURIComponent(rawId)}`
  ];

  for (const targetUrl of candidateUrls) {
    try {
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), 7000);
      const upstream = await fetch(targetUrl, {
        redirect: 'follow',
        headers: {
          'User-Agent': 'Mozilla/5.0 (compatible; FCSeoulPDP/1.0)',
          'Accept': 'image/*,*/*;q=0.8'
        },
        signal: ctrl.signal
      });
      clearTimeout(t);
      const ctype = (upstream.headers.get('content-type') || '').toLowerCase();
      if (upstream.ok && ctype.startsWith('image/')) {
        const arrBuf = await upstream.arrayBuffer();
        const buf = Buffer.from(arrBuf);
        if (buf.length > 100) {
          try {
            if (!fs.existsSync(UPLOADS_DB_DIR)) fs.mkdirSync(UPLOADS_DB_DIR, { recursive: true });
            fs.writeFileSync(binPath, buf);
            fs.writeFileSync(metaPath, JSON.stringify({ contentType: ctype, cachedAt: new Date().toISOString() }), 'utf-8');
          } catch (we) {}
          res.setHeader('Content-Type', ctype);
          res.setHeader('Cache-Control', 'public, max-age=604800');
          res.setHeader('Access-Control-Allow-Origin', '*');
          return res.send(buf);
        }
      }
    } catch (fe) {}
  }

  // Fallback redirect if upstream fetch failed temporarily
  return res.redirect(302, `https://drive.google.com/thumbnail?id=${encodeURIComponent(rawId)}&sz=w1000`);
});

// ============================================================================
// 🔐 Server-side In-Memory Session Token Store (X-PDP-Session / Bearer)
// ============================================================================
const activeSessions = new Map();
const SESSION_TTL_MS = 24 * 60 * 60 * 1000;

function cleanupExpiredSessions() {
  const now = Date.now();
  for (const [token, info] of activeSessions.entries()) {
    if (!info || now - info.createdAt > SESSION_TTL_MS) {
      activeSessions.delete(token);
    }
  }
}

function issueSessionToken(user) {
  cleanupExpiredSessions();
  const token = crypto.randomBytes(32).toString('hex');
  activeSessions.set(token, {
    userId: String(user.id),
    role: user.role || 'player',
    isAdmin: user.isAdmin === true,
    createdAt: Date.now()
  });
  return token;
}

function extractSessionToken(req) {
  const customHeader = String(req.headers?.['x-pdp-session'] || '').trim();
  if (customHeader) return customHeader;
  const authHeader = String(req.headers?.authorization || '');
  if (authHeader.startsWith('Bearer ')) {
    return authHeader.slice(7).trim();
  }
  return '';
}

function getAuthenticatedSession(req) {
  const token = extractSessionToken(req);
  if (!token) return null;
  const info = activeSessions.get(token);
  if (!info) return null;
  if (Date.now() - info.createdAt > SESSION_TTL_MS) {
    activeSessions.delete(token);
    return null;
  }
  const user = serverCache.users[info.userId];
  if (!user) return null;
  return { token, user, info };
}

function requireAdminSession(req, res) {
  const session = getAuthenticatedSession(req);
  if (!session || session.user.isAdmin !== true) {
    // Return JSON 200 with AUTH_REQUIRED code so Cloud Run / upstream proxies never strip 401 bodies
    res.json({
      ok: false,
      code: 'AUTH_REQUIRED',
      error: '관리자 인증이 필요합니다. 관리자 비밀번호를 다시 확인해주세요.'
    });
    return null;
  }
  return session;
}

function isValidUserId(id) {
  return typeof id === 'string' && /^[a-zA-Z0-9._@-]{2,64}$/.test(id);
}

async function verifyUserPassword(user, candidatePw) {
  if (!user || !candidatePw) return false;
  if (user.isSynced && user.pw && user.pw === candidatePw) return true;
  if (!user.pw) {
    try {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 4500);
      const gasRes = await fetch(GAS_WEBAPP_URL, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
        body: JSON.stringify({ action: 'login', id: user.id, pw: candidatePw }),
        signal: controller.signal
      });
      clearTimeout(timeoutId);
      const gasData = await gasRes.json();
      if (gasData && gasData.ok) {
        user.pw = candidatePw;
        user.isSynced = true;
        return true;
      }
    } catch (e) {}
  }
  return false;
}

function migrateUserId(oldId, newId, updatedName) {
  const user = serverCache.users[oldId];
  if (!user) return null;
  const finalId = newId || oldId;
  const finalName = updatedName !== undefined ? updatedName : user.name;

  if (finalId !== oldId) {
    delete serverCache.users[oldId];
    user.id = finalId;
    serverCache.users[finalId] = user;
    mirrorWriteToFirestore(deleteDoc(doc(db, 'users', oldId)));
    for (const [, info] of activeSessions.entries()) {
      if (info && info.userId === oldId) {
        info.userId = finalId;
      }
    }
  }
  if (finalName !== undefined) {
    user.name = finalName;
  }

  // Re-link entries, diaries, matchEvaluations, and bugReports to new ID / updated name
  Object.values(serverCache.entries).forEach(e => {
    if (!e || e.playerId !== oldId) return;
    e.playerId = finalId;
    if (finalName) e.playerName = finalName;
    if (e.entryId) {
      mirrorWriteToFirestore(setDoc(doc(db, 'entries', e.entryId), { playerId: finalId, playerName: e.playerName || '' }, { merge: true }));
    }
  });
  Object.values(serverCache.diaries).forEach(d => {
    if (!d || d.playerId !== oldId) return;
    d.playerId = finalId;
    if (finalName) d.playerName = finalName;
    if (d.diaryId) {
      mirrorWriteToFirestore(setDoc(doc(db, 'diaries', d.diaryId), { playerId: finalId, playerName: d.playerName || '' }, { merge: true }));
    }
  });
  Object.values(serverCache.matchEvaluations).forEach(m => {
    if (!m || m.playerId !== oldId) return;
    m.playerId = finalId;
    if (finalName) m.playerName = finalName;
    const mid = m.matchId || m.id;
    if (mid) {
      mirrorWriteToFirestore(setDoc(doc(db, 'matchEvaluations', mid), { playerId: finalId, playerName: m.playerName || '' }, { merge: true }));
    }
  });
  Object.values(serverCache.bugReports).forEach(r => {
    if (!r || r.userId !== oldId) return;
    r.userId = finalId;
    if (finalName) r.userName = finalName;
    if (r.id) {
      mirrorWriteToFirestore(setDoc(doc(db, 'bugReports', r.id), { userId: finalId, userName: r.userName || '' }, { merge: true }));
    }
  });

  mirrorWriteToFirestore(setDoc(doc(db, 'users', finalId), user, { merge: true }));
  persistServerCacheToDisk();
  return user;
}

function sanitizeUserForClient(u) {
  const isArchived = u.archived === true;
  const cohort = String(u.cohort || '2026').trim() || '2026';
  return {
    id: u.id,
    name: u.name,
    role: u.role || 'player',
    photo: u.photo || '',
    granted: u.granted || false,
    isAdmin: u.isAdmin || false,
    cohort,
    archived: isArchived,
    archivedYear: isArchived ? String(u.archivedYear || cohort) : String(u.archivedYear || ''),
    archivedAt: u.archivedAt || '',
    memo: String(u.memo || ''),
    originSchool: String(u.originSchool || ''),
    position: String(u.position || '')
  };
}

function sanitizeUserForAdmin(u) {
  return {
    ...sanitizeUserForClient(u),
    pw: u.pw || '',
    hasPw: Boolean(u.pw && u.isSynced),
    fatherPhone: String(u.fatherPhone || ''),
    motherPhone: String(u.motherPhone || '')
  };
}

function getAllDataFromServerCache() {
  const users = Object.values(serverCache.users).map(sanitizeUserForClient);
  const entries = Object.values(serverCache.entries).map(item => {
    const copy = { ...item };
    if (copy.weekStartDate) copy.weekStartDate = formatDateKST(copy.weekStartDate);
    return copy;
  });
  const matches = Object.values(serverCache.matchEvaluations).map(item => {
    const copy = { ...item };
    if (copy.matchDate) copy.matchDate = formatDateKST(copy.matchDate);
    return copy;
  }).sort((a, b) => new Date(b.matchDate || b.createdAt || 0) - new Date(a.matchDate || a.createdAt || 0));
  const diaries = Object.values(serverCache.diaries).map(item => {
    const copy = { ...item };
    if (copy.date) copy.date = formatDateKST(copy.date);
    return copy;
  });
  return { ok: true, users, entries, matches, diaries, _engine: 'pdp-server-db', _unlimited: true };
}

// Main API Handler for Dedicated Unlimited Server DB Engine (/api/pdp/* & /api)
async function handleApiRequest(req, res) {
  const payload = req.body || {};
  const action = payload.action || (req.params && req.params.action) || '';

  try {
    switch (action) {
      // 1. 회원가입
      case 'register': {
        const { id, pw, name, role, photo } = payload;
        if (!id || !pw || !name) {
          return res.json({ ok: false, error: '모든 항목을 입력해주세요.' });
        }

        if (serverCache.users[id]) {
          return res.json({ ok: false, error: '이미 사용 중인 아이디입니다.' });
        }

        const isFirst = Object.keys(serverCache.users).length === 0;
        const isAdmin = isFirst && role === 'coach';
        const granted = isFirst || false;
        const safePhoto = extractDataUrlToApiFile(photo || '', `user_${sanitizeFileId(id)}`);
        const newUser = {
          id,
          pw,
          name,
          role: role || 'player',
          photo: safePhoto,
          granted,
          isAdmin,
          cohort: String(payload.cohort || '2027').trim() || '2027',
          archived: false,
          archivedYear: '',
          archivedAt: '',
          memo: String(payload.memo || '').trim(),
          isSynced: true,
          createdAt: new Date().toISOString()
        };

        serverCache.users[id] = newUser;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'users', id), newUser));

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 2. 로그인 (전용 서버 DB 최우선 -> 미일치 시 Firestore/GAS 대조)
      case 'login': {
        const { id, pw } = payload;
        if (!id || !pw) {
          return res.json({ ok: false, error: '아이디와 비밀번호를 입력해주세요.' });
        }

        await ensureServerCacheSeeded();
        let user = serverCache.users[id] || null;

        let isValid = false;
        if (user && user.isSynced && user.pw && user.pw === pw) {
          isValid = true;
        }

        // 서버 캐시에 없거나 미동기화된 경우에만 Firestore 단건 조회 (할당량 절약)
        if (!isValid && !circuitBreaker.check()) {
          try {
            const userSnap = await fsOp(getDoc(doc(db, 'users', id)), 2500);
            if (userSnap.exists()) {
              user = userSnap.data();
              serverCache.users[id] = user;
              persistServerCacheToDisk();
              if (user.isSynced && user.pw && user.pw === pw) {
                isValid = true;
              }
            }
          } catch (e) {
            if (!isQuotaOrTimeoutError(e)) throw e;
          }
        }

        // DB에 동기화되지 않았거나 비밀번호가 일치하지 않거나 캐시에 없는 경우 구글 시트(GAS) 대조
        if (!isValid) {
          try {
            const controller = new AbortController();
            const timeoutId = setTimeout(() => controller.abort(), 5000);
            const gasRes = await fetch(GAS_WEBAPP_URL, {
              method: 'POST',
              headers: { 'Content-Type': 'text/plain;charset=utf-8' },
              body: JSON.stringify({ action: 'login', id, pw }),
              signal: controller.signal
            });
            clearTimeout(timeoutId);
            const gasData = await gasRes.json();
            if (gasData && gasData.ok) {
              isValid = true;
              if (!user) {
                const gasUser = gasData.user || {};
                user = {
                  id,
                  name: gasUser.name || id,
                  role: gasUser.role || 'player',
                  photo: gasUser.photo || '',
                  granted: gasUser.granted !== false,
                  isAdmin: gasUser.isAdmin === true,
                  pw,
                  isSynced: true
                };
              }
              user.pw = pw;
              user.isSynced = true;
              serverCache.users[id] = user;
              persistServerCacheToDisk();
            }
          } catch (gasErr) {
            console.warn('[Google Sheet Login Verification Error]', gasErr.message);
          }
        }

        if (!user) {
          return res.json({ ok: false, error: '등록되지 않은 아이디입니다.' });
        }
        if (!isValid) {
          return res.json({ ok: false, error: '비밀번호가 일치하지 않습니다.' });
        }
        if (user.role === 'player' && user.archived === true) {
          return res.json({ ok: false, error: '졸업(보관) 처리된 계정입니다. 지도자에게 문의하세요.' });
        }

        const sessionToken = issueSessionToken(user);
        return res.json({
          ok: true,
          user: sanitizeUserForClient(user),
          sessionToken,
          _engine: 'pdp-server-db'
        });
      }

      // 2-1. 로그아웃 (서버 세션 토큰 폐기)
      case 'logout': {
        const token = extractSessionToken(req);
        if (token) activeSessions.delete(token);
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 3. 아이디 찾기 (전용 서버 DB 우선 -> 미발견 시 GAS 대조)
      case 'findId': {
        const { name } = payload;
        if (!name) return res.json({ ok: false, error: '이름을 입력해주세요.' });
        await ensureServerCacheSeeded();

        const ids = [];
        Object.values(serverCache.users).forEach(u => {
          if (u && u.name === name && !ids.includes(u.id)) ids.push(u.id);
        });

        if (ids.length === 0) {
          try {
            const gasRes = await fetch(GAS_WEBAPP_URL, {
              method: 'POST',
              headers: { 'Content-Type': 'text/plain;charset=utf-8' },
              body: JSON.stringify({ action: 'findId', name })
            });
            const gasData = await gasRes.json();
            if (gasData && gasData.ok && Array.isArray(gasData.ids)) {
              return res.json({ ok: true, ids: gasData.ids, _engine: 'pdp-server-db' });
            }
          } catch (e) {}
          return res.json({ ok: false, error: '해당 이름으로 가입된 아이디를 찾을 수 없습니다.' });
        }

        return res.json({ ok: true, ids, _engine: 'pdp-server-db' });
      }

      // 4. 비밀번호 변경 (로그인 화면 — 현재 비밀번호 확인 필수)
      case 'resetPw': {
        const id = String(payload.id || '').trim();
        const name = String(payload.name || '').trim();
        const currentPw = String(payload.currentPw || '').trim();
        const newPw = String(payload.newPw || '').trim();
        if (!id || !name || !currentPw || !newPw) {
          return res.json({ ok: false, error: '아이디, 이름, 현재 비밀번호, 새 비밀번호를 모두 입력해주세요. (비밀번호를 잊으신 경우 관리자에게 초기화를 요청하세요.)' });
        }
        if (newPw.length < 4) {
          return res.json({ ok: false, error: '새 비밀번호는 4자 이상 입력해주세요.' });
        }
        await ensureServerCacheSeeded();
        let user = serverCache.users[id] || null;

        if (!user && !circuitBreaker.check()) {
          try {
            const userSnap = await fsOp(getDoc(doc(db, 'users', id)));
            if (userSnap.exists()) {
              user = userSnap.data();
              serverCache.users[id] = user;
            }
          } catch (e) {
            if (!isQuotaOrTimeoutError(e)) throw e;
          }
        }

        if (!user) {
          return res.json({ ok: false, error: '아이디가 존재하지 않습니다.' });
        }
        if (user.name !== name) {
          return res.json({ ok: false, error: '가입된 이름과 일치하지 않습니다.' });
        }
        if (user.role === 'player' && user.archived === true) {
          return res.json({ ok: false, error: '졸업(보관) 처리된 계정입니다. 지도자에게 문의하세요.' });
        }

        const verified = await verifyUserPassword(user, currentPw);
        if (!verified) {
          return res.json({ ok: false, error: '현재 비밀번호가 일치하지 않습니다. 비밀번호를 잊으신 경우 관리자에게 초기화를 요청해주세요.' });
        }

        user.pw = newPw;
        user.isSynced = true;
        serverCache.users[id] = user;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(updateDoc(doc(db, 'users', id), { pw: newPw, isSynced: true }));

        try {
          fetch(GAS_WEBAPP_URL, {
            method: 'POST',
            headers: { 'Content-Type': 'text/plain;charset=utf-8' },
            body: JSON.stringify({ action: 'resetPw', id, name, newPw })
          }).catch(() => {});
        } catch (e) {}

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 5. 사용자 목록 조회 (전용 서버 DB 즉시 응답 - 0 Firestore 읽기)
      case 'listUsers': {
        if (Object.keys(serverCache.users).length === 0) {
          await ensureServerCacheSeeded();
        }
        const users = Object.values(serverCache.users).map(sanitizeUserForClient);
        return res.json({ ok: true, users, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 6. 가입 승인 및 역할 지정 (관리자 전용)
      case 'setRoleAndApprove': {
        if (!requireAdminSession(req, res)) return;
        const { targetId, role, cohort } = payload;
        if (!targetId || !serverCache.users[targetId]) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }
        const safeRole = role === 'coach' ? 'coach' : 'player';
        const updates = { role: safeRole, granted: true };
        if (cohort) {
          updates.cohort = String(cohort).trim();
          serverCache.users[targetId].cohort = updates.cohort;
        }
        serverCache.users[targetId].role = safeRole;
        serverCache.users[targetId].granted = true;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(updateDoc(doc(db, 'users', targetId), updates));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 7. 권한 부여/회수 (관리자 전용)
      case 'setPermission': {
        if (!requireAdminSession(req, res)) return;
        const { targetId, granted } = payload;
        if (!targetId || !serverCache.users[targetId]) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }
        serverCache.users[targetId].granted = Boolean(granted);
        persistServerCacheToDisk();
        mirrorWriteToFirestore(updateDoc(doc(db, 'users', targetId), { granted: Boolean(granted) }));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 7-1. 사용자 프로필 사진 수정 (본인 또는 관리자 세션 확인)
      case 'updateUserPhoto': {
        const session = getAuthenticatedSession(req);
        const userId = String(payload.userId || '').trim();
        if (!userId) return res.json({ ok: false, error: '사용자 ID가 필요합니다.' });
        if (!session) {
          return res.json({ ok: false, code: 'AUTH_REQUIRED', error: '세션 확인이 필요합니다. 다시 로그인하거나 비밀번호를 확인해주세요.' });
        }
        if (!session.user.isAdmin && session.user.id !== userId) {
          return res.json({ ok: false, error: '본인의 프로필 사진만 수정할 수 있습니다.' });
        }
        const safePhoto = extractDataUrlToApiFile(payload.photo || '', `user_${sanitizeFileId(userId)}`);
        if (serverCache.users[userId]) {
          serverCache.users[userId].photo = safePhoto;
          persistServerCacheToDisk();
        }
        mirrorWriteToFirestore(updateDoc(doc(db, 'users', userId), { photo: safePhoto }));
        return res.json({ ok: true, photo: safePhoto, _engine: 'pdp-server-db' });
      }

      // 7-2. 본인 계정(아이디 / 비밀번호) 직접 수정 (선수·지도자 본인 확인 필수, 권한 필드 변경 불가)
      case 'updateSelfCredentials': {
        await ensureServerCacheSeeded();
        const session = getAuthenticatedSession(req);
        const currentId = String(payload.currentId || (session ? session.user.id : '')).trim();
        const currentPw = String(payload.currentPw || '');
        const rawNewId = payload.newId !== undefined ? String(payload.newId).trim() : currentId;
        const newPw = payload.newPw !== undefined ? String(payload.newPw).trim() : '';

        if (!currentId || !currentPw) {
          return res.json({ ok: false, error: '현재 비밀번호를 입력해주세요.' });
        }
        if (session && session.user.id !== currentId) {
          return res.json({ ok: false, error: '본인의 계정만 수정할 수 있습니다.' });
        }

        const user = serverCache.users[currentId];
        if (!user) {
          return res.json({ ok: false, error: '계정 정보를 찾을 수 없습니다.' });
        }
        if (user.role === 'player' && user.archived === true) {
          return res.json({ ok: false, error: '졸업(보관) 처리된 계정입니다. 지도자에게 문의하세요.' });
        }

        const verified = await verifyUserPassword(user, currentPw);
        if (!verified) {
          return res.json({ ok: false, error: '현재 비밀번호가 일치하지 않습니다.' });
        }

        const targetNewId = rawNewId || currentId;
        const isIdChanged = targetNewId !== currentId;
        const isPwChanged = newPw.length > 0;

        if (!isIdChanged && !isPwChanged) {
          return res.json({ ok: false, error: '변경할 새 아이디 또는 새 비밀번호를 입력해주세요.' });
        }

        if (isIdChanged) {
          if (!isValidUserId(targetNewId)) {
            return res.json({ ok: false, error: '아이디는 2~64자의 영문, 숫자, .(점), _, @, - 만 사용할 수 있습니다.' });
          }
          if (serverCache.users[targetNewId]) {
            return res.json({ ok: false, error: '이미 사용 중인 아이디입니다. 다른 아이디를 입력해주세요.' });
          }
        }

        if (isPwChanged && newPw.length < 4) {
          return res.json({ ok: false, error: '새 비밀번호는 4자 이상 입력해주세요.' });
        }

        if (isPwChanged) {
          user.pw = newPw;
          user.isSynced = true;
        }

        const updatedUser = isIdChanged ? migrateUserId(currentId, targetNewId) : user;
        if (!isIdChanged) {
          persistServerCacheToDisk();
          mirrorWriteToFirestore(setDoc(doc(db, 'users', currentId), { pw: updatedUser.pw, isSynced: true }, { merge: true }));
        }

        if (isPwChanged && !isIdChanged) {
          try {
            fetch(GAS_WEBAPP_URL, {
              method: 'POST',
              headers: { 'Content-Type': 'text/plain;charset=utf-8' },
              body: JSON.stringify({ action: 'resetPw', id: updatedUser.id, name: updatedUser.name, newPw: updatedUser.pw })
            }).catch(() => {});
          } catch (e) {}
        }

        const freshToken = issueSessionToken(updatedUser);
        return res.json({
          ok: true,
          user: sanitizeUserForClient(updatedUser),
          sessionToken: freshToken,
          oldId: currentId,
          newId: updatedUser.id,
          _engine: 'pdp-server-db'
        });
      }

      // 8. 계정 삭제 (관리자 전용)
      case 'deleteUser': {
        if (!requireAdminSession(req, res)) return;
        const { targetId, deleteEntries } = payload;
        if (!targetId || targetId === 'admin') {
          return res.json({ ok: false, error: '삭제할 수 없는 계정입니다.' });
        }
        delete serverCache.users[targetId];
        if (deleteEntries) {
          Object.keys(serverCache.entries).forEach(k => {
            if (serverCache.entries[k]?.playerId === targetId) delete serverCache.entries[k];
          });
          Object.keys(serverCache.diaries).forEach(k => {
            if (serverCache.diaries[k]?.playerId === targetId) delete serverCache.diaries[k];
          });
          Object.keys(serverCache.matchEvaluations).forEach(k => {
            if (serverCache.matchEvaluations[k]?.playerId === targetId) delete serverCache.matchEvaluations[k];
          });
        }
        persistServerCacheToDisk();

        if (!circuitBreaker.check()) {
          (async () => {
            try {
              await fsOp(deleteDoc(doc(db, 'users', targetId)));
              if (deleteEntries) {
                const eq = query(collection(db, 'entries'), where('playerId', '==', targetId));
                const eSnap = await fsOp(getDocs(eq));
                await Promise.all(eSnap.docs.map(d => fsOp(deleteDoc(d.ref))));
                const dq = query(collection(db, 'diaries'), where('playerId', '==', targetId));
                const dSnap = await fsOp(getDocs(dq));
                await Promise.all(dSnap.docs.map(d => fsOp(deleteDoc(d.ref))));
                const mq = query(collection(db, 'matchEvaluations'), where('playerId', '==', targetId));
                const mSnap = await fsOp(getDocs(mq));
                await Promise.all(mSnap.docs.map(d => fsOp(deleteDoc(d.ref))));
              }
            } catch (e) {}
          })();
        }
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 8-1. ADMIN 전용 전체 계정 ID/PW 조회
      case 'adminListCredentials': {
        if (!requireAdminSession(req, res)) return;
        await ensureServerCacheSeeded();

        const entryCounts = {};
        const matchCounts = {};
        const diaryCounts = {};
        Object.values(serverCache.entries).forEach(e => {
          if (e && e.playerId) entryCounts[e.playerId] = (entryCounts[e.playerId] || 0) + 1;
        });
        Object.values(serverCache.matchEvaluations).forEach(m => {
          if (m && m.playerId) matchCounts[m.playerId] = (matchCounts[m.playerId] || 0) + 1;
        });
        Object.values(serverCache.diaries).forEach(d => {
          if (d && d.playerId) diaryCounts[d.playerId] = (diaryCounts[d.playerId] || 0) + 1;
        });

        const all = Object.values(serverCache.users).map(u => ({
          ...sanitizeUserForAdmin(u),
          entryCount: entryCounts[u.id] || 0,
          matchCount: matchCounts[u.id] || 0,
          diaryCount: diaryCounts[u.id] || 0
        }));

        const coaches = all
          .filter(u => u.role === 'coach' || u.isAdmin)
          .sort((a, b) => (b.isAdmin ? 1 : 0) - (a.isAdmin ? 1 : 0) || a.name.localeCompare(b.name, 'ko'));
        const players = all
          .filter(u => u.role === 'player' && !u.isAdmin)
          .sort((a, b) => {
            const archDiff = (a.archived ? 1 : 0) - (b.archived ? 1 : 0);
            if (archDiff !== 0) return archDiff;
            const cohDiff = String(b.cohort || '2026').localeCompare(String(a.cohort || '2026'));
            if (cohDiff !== 0) return cohDiff;
            return a.name.localeCompare(b.name, 'ko');
          });

        return res.json({ ok: true, coaches, players, _engine: 'pdp-server-db' });
      }

      // 8-1a. ADMIN 전용 단건 계정 상세 조회 (수정 모달용)
      case 'adminGetUser': {
        if (!requireAdminSession(req, res)) return;
        const targetId = String(payload.targetId || '').trim();
        const u = serverCache.users[targetId];
        if (!u) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }
        return res.json({ ok: true, user: sanitizeUserForAdmin(u), _engine: 'pdp-server-db' });
      }

      // 8-2. ADMIN 전용 바로 접속 (테스트 계정 세션 발급)
      case 'adminImpersonate': {
        if (!requireAdminSession(req, res)) return;
        const { targetId } = payload;
        if (!targetId || !serverCache.users[targetId]) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }
        const targetUser = serverCache.users[targetId];
        const targetToken = issueSessionToken(targetUser);
        return res.json({
          ok: true,
          user: sanitizeUserForClient(targetUser),
          sessionToken: targetToken,
          _engine: 'pdp-server-db'
        });
      }

      // 8-3. ADMIN 전용 비밀번호 재설정
      case 'adminResetPw': {
        if (!requireAdminSession(req, res)) return;
        const { targetId, newPw } = payload;
        const cleanPw = String(newPw || '').trim();
        if (!targetId || !serverCache.users[targetId]) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }
        if (cleanPw.length < 4) {
          return res.json({ ok: false, error: '비밀번호는 4자 이상 입력해주세요.' });
        }
        const targetUser = serverCache.users[targetId];
        targetUser.pw = cleanPw;
        targetUser.isSynced = true;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(updateDoc(doc(db, 'users', targetId), { pw: cleanPw, isSynced: true }));

        try {
          fetch(GAS_WEBAPP_URL, {
            method: 'POST',
            headers: { 'Content-Type': 'text/plain;charset=utf-8' },
            body: JSON.stringify({ action: 'resetPw', id: targetId, name: targetUser.name, newPw: cleanPw })
          }).catch(() => {});
        } catch (e) {}

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 8-4. ADMIN 전용 체크박스 일괄 졸업(보관) / 복원 / 기수 변경
      case 'adminBatchArchive': {
        if (!requireAdminSession(req, res)) return;
        const targetIds = Array.isArray(payload.targetIds) ? payload.targetIds.map(id => String(id).trim()).filter(Boolean) : [];
        if (!targetIds.length) {
          return res.json({ ok: false, error: '대상 선수를 선택해주세요.' });
        }
        const hasArchivedFlag = typeof payload.archived === 'boolean';
        const archived = payload.archived === true;
        const cohort = payload.cohort ? String(payload.cohort).trim() : '';
        const archivedYear = payload.archivedYear ? String(payload.archivedYear).trim() : '';
        const updatedIds = [];
        const nowIso = new Date().toISOString();

        targetIds.forEach(id => {
          const u = serverCache.users[id];
          if (!u || u.isAdmin || u.role !== 'player') return;
          const updates = {};
          if (cohort) {
            u.cohort = cohort;
            updates.cohort = cohort;
          }
          if (hasArchivedFlag) {
            u.archived = archived;
            updates.archived = archived;
            if (archived) {
              const yr = archivedYear || cohort || String(u.cohort || '2026');
              u.archivedYear = yr;
              u.archivedAt = nowIso;
              updates.archivedYear = yr;
              updates.archivedAt = nowIso;
            } else {
              u.archivedYear = '';
              u.archivedAt = '';
              updates.archivedYear = '';
              updates.archivedAt = '';
            }
          }
          updatedIds.push(id);
          mirrorWriteToFirestore(setDoc(doc(db, 'users', id), updates, { merge: true }));
        });

        persistServerCacheToDisk();
        return res.json({ ok: true, updatedCount: updatedIds.length, updatedIds, _engine: 'pdp-server-db' });
      }

      // 8-5. ADMIN 전용 신규 선수/지도자 계정 직접 등록 (2027 신입 선수 등)
      case 'adminCreateUser': {
        if (!requireAdminSession(req, res)) return;
        const id = String(payload.id || '').trim();
        const pw = String(payload.pw || '').trim();
        const name = String(payload.name || '').trim();
        const role = payload.role === 'coach' ? 'coach' : 'player';
        const cohort = String(payload.cohort || '2027').trim() || '2027';
        const originSchool = String(payload.originSchool || '').trim();
        const position = String(payload.position || '').trim();
        const fatherPhone = String(payload.fatherPhone || '').trim();
        const motherPhone = String(payload.motherPhone || '').trim();
        const rawMemo = String(payload.memo || '').trim();
        const memo = rawMemo || [position, originSchool].filter(Boolean).join(' · ');

        if (!id || !pw || !name) {
          return res.json({ ok: false, error: '아이디, 비밀번호, 이름을 모두 입력해주세요.' });
        }
        if (!isValidUserId(id)) {
          return res.json({ ok: false, error: '아이디는 2~64자의 영문, 숫자, .(점), _, @, - 만 사용할 수 있습니다.' });
        }
        if (pw.length < 4) {
          return res.json({ ok: false, error: '비밀번호는 4자 이상 입력해주세요.' });
        }
        if (serverCache.users[id]) {
          return res.json({ ok: false, error: '이미 사용 중인 아이디입니다.' });
        }

        const newUser = {
          id,
          pw,
          name,
          role,
          photo: '',
          granted: true,
          isAdmin: false,
          cohort,
          archived: false,
          archivedYear: '',
          archivedAt: '',
          memo,
          originSchool,
          position,
          fatherPhone,
          motherPhone,
          isSynced: true,
          createdAt: new Date().toISOString()
        };
        serverCache.users[id] = newUser;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'users', id), newUser));

        return res.json({ ok: true, user: sanitizeUserForClient(newUser), _engine: 'pdp-server-db' });
      }

      // 8-6. ADMIN 전용 계정 전체 정보 수정 (관리자만 모든 계정 수정 가능)
      case 'adminUpdateUser': {
        if (!requireAdminSession(req, res)) return;
        const targetId = String(payload.targetId || '').trim();
        const targetUser = serverCache.users[targetId];
        if (!targetId || !targetUser) {
          return res.json({ ok: false, error: '대상 계정을 찾을 수 없습니다.' });
        }

        const newId = payload.newId !== undefined ? String(payload.newId).trim() : targetId;
        const name = payload.name !== undefined ? String(payload.name).trim() : targetUser.name;
        const newPw = payload.newPw !== undefined ? String(payload.newPw).trim() : '';
        const role = payload.role === 'coach' ? 'coach' : (payload.role === 'player' ? 'player' : targetUser.role);
        const cohort = payload.cohort !== undefined ? (String(payload.cohort).trim() || '2026') : (targetUser.cohort || '2026');
        const originSchool = payload.originSchool !== undefined ? String(payload.originSchool).trim() : String(targetUser.originSchool || '');
        const position = payload.position !== undefined ? String(payload.position).trim() : String(targetUser.position || '');
        const fatherPhone = payload.fatherPhone !== undefined ? String(payload.fatherPhone).trim() : String(targetUser.fatherPhone || '');
        const motherPhone = payload.motherPhone !== undefined ? String(payload.motherPhone).trim() : String(targetUser.motherPhone || '');
        const rawMemo = payload.memo !== undefined ? String(payload.memo).trim() : String(targetUser.memo || '');
        const memo = rawMemo || [position, originSchool].filter(Boolean).join(' · ');

        if (!name) {
          return res.json({ ok: false, error: '이름을 입력해주세요.' });
        }
        if (newId !== targetId) {
          if (!isValidUserId(newId)) {
            return res.json({ ok: false, error: '아이디는 2~64자의 영문, 숫자, .(점), _, @, - 만 사용할 수 있습니다.' });
          }
          if (serverCache.users[newId]) {
            return res.json({ ok: false, error: '이미 사용 중인 아이디입니다.' });
          }
        }
        if (newPw && newPw.length < 4) {
          return res.json({ ok: false, error: '비밀번호는 4자 이상 입력해주세요.' });
        }

        // Protect primary admin account from accidental lockout
        if (targetUser.isAdmin) {
          targetUser.role = 'coach';
          targetUser.granted = true;
          targetUser.archived = false;
        } else {
          targetUser.role = role;
          if (typeof payload.granted === 'boolean') targetUser.granted = payload.granted;
          if (typeof payload.archived === 'boolean') {
            targetUser.archived = payload.archived;
            if (payload.archived) {
              targetUser.archivedYear = String(payload.archivedYear || cohort || '2026').trim();
              targetUser.archivedAt = targetUser.archivedAt || new Date().toISOString();
            } else {
              targetUser.archivedYear = '';
              targetUser.archivedAt = '';
            }
          }
        }

        targetUser.cohort = cohort;
        targetUser.originSchool = originSchool;
        targetUser.position = position;
        targetUser.fatherPhone = fatherPhone;
        targetUser.motherPhone = motherPhone;
        targetUser.memo = memo;
        targetUser.updatedAt = new Date().toISOString();
        if (newPw) {
          targetUser.pw = newPw;
          targetUser.isSynced = true;
        }

        const updatedUser = migrateUserId(targetId, newId, name);
        return res.json({
          ok: true,
          user: sanitizeUserForAdmin(updatedUser),
          oldId: targetId,
          newId: updatedUser.id,
          _engine: 'pdp-server-db'
        });
      }

      // 9. 주기화 일지 목록 (전용 서버 DB 즉시 응답)
      case 'listEntries': {
        const { playerId, type } = payload;
        if (Object.keys(serverCache.entries).length === 0) {
          await ensureServerCacheSeeded();
        }
        const entries = Object.values(serverCache.entries)
          .filter(e => {
            if (!e || e.playerId !== playerId) return false;
            if (type && e.type !== type) return false;
            return true;
          })
          .map(e => ({ ...e, weekStartDate: e.weekStartDate ? formatDateKST(e.weekStartDate) : '' }));
        return res.json({ ok: true, entries, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 10. 특정 주기화 일지 조회 (전용 서버 DB 즉시 응답)
      case 'getEntry': {
        const { entryId } = payload;
        if (Object.keys(serverCache.entries).length === 0) {
          await ensureServerCacheSeeded();
        }
        const cached = serverCache.entries[entryId];
        if (!cached) {
          return res.json({ ok: false, error: '일지를 찾을 수 없습니다.' });
        }
        return res.json({ ok: true, entry: cached, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 11. 주기화 일지 저장
      case 'saveEntry': {
        const entry = payload.entry;
        if (!entry) return res.json({ ok: false, error: '저장할 일지 데이터가 없습니다.' });
        if (!entry.entryId) {
          entry.entryId = `entry_${entry.playerId}_${entry.type}_${entry.weekStartDate}_${Date.now()}`;
        }
        entry.updatedAt = new Date().toISOString();
        serverCache.entries[entry.entryId] = entry;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'entries', entry.entryId), entry));
        return res.json({ ok: true, entryId: entry.entryId, _engine: 'pdp-server-db' });
      }

      // 12. 주기화 일지 삭제
      case 'deleteEntry': {
        const { entryId } = payload;
        delete serverCache.entries[entryId];
        persistServerCacheToDisk();
        mirrorWriteToFirestore(deleteDoc(doc(db, 'entries', entryId)));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 12-1. 주기화 일지 정보(이름, 시작일, 유형) 단건 수정 및 이동
      case 'updateEntryMeta': {
        const { entryId, weekLabel, weekStartDate, type } = payload;
        if (!entryId) return res.json({ ok: false, error: 'entryId가 필요합니다.' });
        const updates = { updatedAt: new Date().toISOString() };
        if (weekLabel !== undefined) updates.weekLabel = weekLabel;
        if (weekStartDate !== undefined) updates.weekStartDate = weekStartDate;
        if (type !== undefined) updates.type = type;

        if (serverCache.entries[entryId]) {
          Object.assign(serverCache.entries[entryId], updates);
          persistServerCacheToDisk();
        }
        mirrorWriteToFirestore(setDoc(doc(db, 'entries', entryId), updates, { merge: true }));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 12-2. 파편화된 주기화 일지 하나로 묶기 (일괄 날짜/바퀴명/유형 통일)
      case 'batchUpdateEntryMeta': {
        const { entryIds, targetWeekLabel, targetWeekStartDate, targetType } = payload;
        if (!Array.isArray(entryIds) || entryIds.length === 0) {
          return res.json({ ok: false, error: '선택된 일지가 없습니다.' });
        }
        const updates = { updatedAt: new Date().toISOString() };
        if (targetWeekLabel) updates.weekLabel = targetWeekLabel;
        if (targetWeekStartDate) updates.weekStartDate = targetWeekStartDate;
        if (targetType) updates.type = targetType;

        entryIds.forEach(id => {
          if (serverCache.entries[id]) {
            Object.assign(serverCache.entries[id], updates);
          }
          mirrorWriteToFirestore(setDoc(doc(db, 'entries', id), updates, { merge: true }));
        });
        persistServerCacheToDisk();
        return res.json({ ok: true, count: entryIds.length, _engine: 'pdp-server-db' });
      }

      // 12-3. 경기 평가 일괄 수정 및 하나로 묶기 (경기명/일자 통일)
      case 'batchUpdateMatchMeta': {
        const { matchIds, targetMatchDate, targetOpponent, targetPeriodTopic } = payload;
        if (!Array.isArray(matchIds) || matchIds.length === 0) {
          return res.json({ ok: false, error: '선택된 경기 평가가 없습니다.' });
        }
        const updates = { updatedAt: new Date().toISOString() };
        if (targetMatchDate) updates.matchDate = targetMatchDate;
        if (targetOpponent !== undefined) updates.opponent = targetOpponent;
        if (targetPeriodTopic) updates.periodTopic = targetPeriodTopic;

        matchIds.forEach(id => {
          if (serverCache.matchEvaluations[id]) {
            Object.assign(serverCache.matchEvaluations[id], updates);
          }
          mirrorWriteToFirestore(setDoc(doc(db, 'matchEvaluations', id), updates, { merge: true }));
        });
        persistServerCacheToDisk();
        return res.json({ ok: true, count: matchIds.length, _engine: 'pdp-server-db' });
      }

      // 13. 포토 일지 목록 (전용 서버 DB 최우선 즉시 응답 -> 0 Firestore 읽기)
      case 'listDiary': {
        const { playerId } = payload;
        if (Object.keys(serverCache.diaries).length === 0) {
          await ensureServerCacheSeeded();
        }
        let diary = Object.values(serverCache.diaries)
          .filter(d => d && d.playerId === playerId)
          .map(d => ({ ...d, date: d.date ? formatDateKST(d.date) : '' }));

        if (diary.length === 0 && playerId) {
          try {
            const ctrl = new AbortController();
            const t = setTimeout(() => ctrl.abort(), 4500);
            const dRes = await fetch(GAS_WEBAPP_URL, {
              method: 'POST',
              headers: { 'Content-Type': 'text/plain;charset=utf-8' },
              body: JSON.stringify({ action: 'listDiary', playerId: String(playerId) }),
              signal: ctrl.signal
            });
            clearTimeout(t);
            const dData = await dRes.json();
            if (dData && dData.ok && Array.isArray(dData.diary)) {
              dData.diary.forEach((d, idx) => {
                if (d) {
                  const cleanDate = formatDateKST(d.date);
                  const diaryId = d.diaryId || `diary_${playerId}_${cleanDate}_${idx}`;
                  const item = {
                    ...d,
                    diaryId,
                    playerId: String(playerId),
                    date: cleanDate
                  };
                  serverCache.diaries[diaryId] = item;
                  diary.push(item);
                }
              });
              persistServerCacheToDisk();
            }
          } catch (e) {}
        }
        return res.json({ ok: true, diary, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 14. 포토 일지 저장 (base64 사진은 자동으로 uploads_db에 영구 저장)
      case 'saveDiary': {
        const { playerId, playerName, date, photoUrl, memo } = payload;
        const cleanDate = formatDateKST(date);
        const diaryId = `diary_${playerId}_${cleanDate}_${Date.now()}`;
        const safePhotoUrl = extractDataUrlToApiFile(photoUrl || '', `diary_img_${sanitizeFileId(diaryId)}`);
        const diaryData = {
          diaryId,
          playerId,
          playerName,
          date: cleanDate,
          photoUrl: safePhotoUrl,
          memo: memo || '',
          createdAt: new Date().toISOString()
        };
        serverCache.diaries[diaryId] = diaryData;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'diaries', diaryId), diaryData));
        return res.json({ ok: true, diaryId, photoUrl: safePhotoUrl, _engine: 'pdp-server-db' });
      }

      // 15. 포토 일지 메모 수정
      case 'updateDiaryMemo': {
        const { diaryId, memo } = payload;
        if (serverCache.diaries[diaryId]) {
          serverCache.diaries[diaryId].memo = memo;
          persistServerCacheToDisk();
        }
        mirrorWriteToFirestore(updateDoc(doc(db, 'diaries', diaryId), { memo }));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 16. 포토 일지 삭제
      case 'deleteDiary': {
        const { diaryId } = payload;
        delete serverCache.diaries[diaryId];
        persistServerCacheToDisk();
        mirrorWriteToFirestore(deleteDoc(doc(db, 'diaries', diaryId)));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 17. 경기 평가 목록 조회 (전용 서버 DB 최우선 즉시 응답, 선수는 본인 것만/지도자는 전체 또는 선택한 선수)
      case 'listMatchEvaluations': {
        const { playerId, requesterId, requesterRole } = payload;
        const reqUser = requesterId ? serverCache.users[requesterId] : null;
        const isRequesterPlayer = requesterRole === 'player' || (reqUser && reqUser.role === 'player');
        const effectivePlayerId = isRequesterPlayer ? (requesterId || playerId) : (playerId || '');

        const matches = Object.values(serverCache.matchEvaluations)
          .filter(m => m && (!effectivePlayerId || m.playerId === effectivePlayerId))
          .map(m => ({ ...m, matchDate: m.matchDate ? formatDateKST(m.matchDate) : '' }))
          .sort((a, b) => new Date(b.matchDate || b.createdAt || 0) - new Date(a.matchDate || a.createdAt || 0));
        return res.json({ ok: true, matches, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 18. 경기 평가 저장 (신규 등록 및 지도자/선수 수정 지원)
      case 'saveMatchEvaluation': {
        const match = payload.match;
        if (!match) return res.json({ ok: false, error: '저장할 경기 평가 데이터가 없습니다.' });
        const targetId = match.matchId || match.id;
        if (targetId) {
          match.matchId = targetId;
          match.id = targetId;
        } else {
          match.matchId = `match_${match.playerId}_${match.matchDate}_${Date.now()}`;
          match.id = match.matchId;
        }
        match.updatedAt = new Date().toISOString();
        if (!match.createdAt) match.createdAt = new Date().toISOString();

        serverCache.matchEvaluations[match.matchId] = match;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'matchEvaluations', match.matchId), match, { merge: true }));
        return res.json({ ok: true, matchId: match.matchId, _engine: 'pdp-server-db' });
      }

      // 19. 경기 평가 삭제
      case 'deleteMatchEvaluation': {
        const { matchId } = payload;
        delete serverCache.matchEvaluations[matchId];
        persistServerCacheToDisk();
        mirrorWriteToFirestore(deleteDoc(doc(db, 'matchEvaluations', matchId)));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 20. 전체 대시보드 데이터 조회 (전용 서버 DB 즉시 응답 - 0 Firestore 읽기)
      case 'getAllData': {
        if (Object.keys(serverCache.users).length === 0 || Object.keys(serverCache.diaries).length === 0) {
          await ensureServerCacheSeeded();
        }
        return res.json(getAllDataFromServerCache());
      }

      // 21. 오류 및 불편사항 제보 등록
      case 'submitBugReport': {
        const { userId, userName, userRole, content, screen, userAgent, systemLogs } = payload;
        if (!content || !content.trim()) return res.json({ ok: false, error: '제보 내용을 입력해주세요.' });
        const reportId = 'report_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7);
        const now = new Date();
        const reportData = {
          id: reportId,
          userId: userId || 'anonymous',
          userName: userName || '익명',
          userRole: userRole || 'player',
          content: content.trim(),
          screen: screen || '',
          userAgent: userAgent || '',
          systemLogs: Array.isArray(systemLogs) ? systemLogs.slice(-50) : [],
          createdAt: now.toISOString(),
          createdAtFormatted: now.toLocaleString('ko-KR', {
            year: 'numeric',
            month: 'numeric',
            day: 'numeric',
            hour: 'numeric',
            minute: 'numeric',
            second: 'numeric',
            hour12: true
          }),
          status: 'pending',
          adminReply: '',
          adminReplyDate: ''
        };

        serverCache.bugReports[reportId] = reportData;
        persistServerCacheToDisk();
        mirrorWriteToFirestore(setDoc(doc(db, 'bugReports', reportId), reportData));
        return res.json({ ok: true, report: reportData, _engine: 'pdp-server-db' });
      }

      // 22. 오류 제보 목록 조회 (전용 서버 DB 즉시 응답)
      case 'listBugReports': {
        const { requesterId, isAdmin } = payload;
        const reports = Object.values(serverCache.bugReports)
          .filter(r => r && (isAdmin || r.userId === requesterId))
          .sort((a, b) => new Date(b.createdAt || 0) - new Date(a.createdAt || 0));
        return res.json({ ok: true, reports, _engine: 'pdp-server-db' });
      }

      // 23. 오류 제보 답변 등록/수정 (관리자 전용)
      case 'replyBugReport': {
        const { reportId, adminReply } = payload;
        if (!reportId) return res.json({ ok: false, error: '제보 ID가 필요합니다.' });
        const now = new Date();
        const dateStr = now.toLocaleString('ko-KR', {
          year: 'numeric',
          month: 'numeric',
          day: 'numeric',
          hour: 'numeric',
          minute: 'numeric',
          second: 'numeric',
          hour12: true
        });
        const updates = {
          adminReply: adminReply || '',
          adminReplyDate: adminReply ? dateStr : '',
          status: adminReply ? 'replied' : 'pending'
        };
        if (serverCache.bugReports[reportId]) {
          Object.assign(serverCache.bugReports[reportId], updates);
          persistServerCacheToDisk();
        }
        mirrorWriteToFirestore(updateDoc(doc(db, 'bugReports', reportId), updates));
        return res.json({ ok: true, adminReply, adminReplyDate: dateStr, _engine: 'pdp-server-db' });
      }

      // 24. 오류 제보 삭제 (관리자 전용)
      case 'deleteBugReport': {
        const { reportId } = payload;
        if (!reportId) return res.json({ ok: false, error: '제보 ID가 필요합니다.' });
        delete serverCache.bugReports[reportId];
        persistServerCacheToDisk();
        mirrorWriteToFirestore(deleteDoc(doc(db, 'bugReports', reportId)));
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 25. 파일 / 사진 / 동영상 업로드 (전용 서버 uploads_db 디스크에 즉시 영구 저장)
      case 'uploadFile': {
        const fileContent = payload.base64 || payload.fileData || payload.data;
        const fname = payload.filename || payload.fileName || 'file';
        const mtype = payload.mimeType || payload.fileType || 'application/octet-stream';
        if (!fileContent) return res.json({ ok: false, error: '파일 데이터가 없습니다.' });
        const fileId = `file_${Date.now()}_${Math.random().toString(36).substring(2, 8)}`;
        const fileRecord = {
          fileId,
          filename: fname,
          mimeType: mtype,
          data: fileContent,
          createdAt: new Date().toISOString()
        };
        saveUploadedFileToDisk(fileId, fileRecord);
        mirrorWriteToFirestore(setDoc(doc(db, 'files', fileId), fileRecord));

        const viewUrl = `/api/files/${fileId}`;
        return res.json({ ok: true, viewUrl, directUrl: viewUrl, fileUrl: viewUrl, _engine: 'pdp-server-db' });
      }

      // 26. 구글 스프레드시트 데이터 가져오기 (마이그레이션)
      case 'importFromGoogleSheets': {
        const { sheetUrl } = payload;
        if (!sheetUrl) return res.json({ ok: false, error: '구글 스프레드시트 웹앱 URL을 입력해주세요.' });

        try {
          const gasRes = await fetch(sheetUrl, {
            method: 'POST',
            headers: { 'Content-Type': 'text/plain;charset=utf-8' },
            body: JSON.stringify({ action: 'getAllData', requesterId: 'admin' })
          });
          const gasData = await gasRes.json();
          if (!gasData || !gasData.ok) {
            return res.json({ ok: false, error: '구글 스프레드시트에서 데이터를 가져오지 못했습니다: ' + (gasData?.error || '응답 오류') });
          }

          let userCount = 0;
          let entryCount = 0;
          let diaryCount = 0;

          if (Array.isArray(gasData.users)) {
            for (const u of gasData.users) {
              if (u.id) {
                const userObj = {
                  id: String(u.id),
                  pw: u.pw || null,
                  name: u.name || String(u.id),
                  role: u.role || 'player',
                  photo: u.photo || '',
                  granted: u.granted !== false,
                  isAdmin: u.isAdmin === true,
                  isSynced: !!u.pw,
                  importedAt: new Date().toISOString()
                };
                serverCache.users[String(u.id)] = userObj;
                mirrorWriteToFirestore(setDoc(doc(db, 'users', String(u.id)), userObj, { merge: true }));
                userCount++;
              }
            }
          }

          if (Array.isArray(gasData.entries)) {
            for (const e of gasData.entries) {
              const entryId = e.entryId || `entry_${e.playerId}_${e.type}_${e.weekStartDate}_${Date.now()}`;
              e.entryId = entryId;
              e.importedAt = new Date().toISOString();
              serverCache.entries[entryId] = e;
              mirrorWriteToFirestore(setDoc(doc(db, 'entries', entryId), e, { merge: true }));
              entryCount++;
            }
          }

          if (Array.isArray(gasData.users)) {
            for (const u of gasData.users) {
              if (u.role === 'player' && u.id) {
                try {
                  const dRes = await fetch(sheetUrl, {
                    method: 'POST',
                    headers: { 'Content-Type': 'text/plain;charset=utf-8' },
                    body: JSON.stringify({ action: 'listDiary', playerId: String(u.id) })
                  });
                  const dData = await dRes.json();
                  if (dData && dData.ok && Array.isArray(dData.diary)) {
                    for (const d of dData.diary) {
                      const cleanDate = formatDateKST(d.date);
                      const diaryId = d.diaryId || `diary_${u.id}_${cleanDate}_${Date.now()}`;
                      d.diaryId = diaryId;
                      d.playerId = String(u.id);
                      if (d.date) d.date = cleanDate;
                      d.importedAt = new Date().toISOString();
                      serverCache.diaries[diaryId] = d;
                      mirrorWriteToFirestore(setDoc(doc(db, 'diaries', diaryId), d, { merge: true }));
                      diaryCount++;
                    }
                  }
                } catch (de) {
                  console.warn('Diary import notice for player ' + u.id + ':', de.message);
                }
              }
            }
          }

          persistServerCacheToDisk();
          return res.json({
            ok: true,
            message: `성공적으로 데이터를 가져왔습니다. (선수/지도자: ${userCount}명, 훈련일지: ${entryCount}건, 포토일지: ${diaryCount}건)`,
            userCount,
            entryCount,
            diaryCount,
            _engine: 'pdp-server-db'
          });
        } catch (fetchErr) {
          return res.json({ ok: false, error: '구글 스프레드시트 통신 실패: ' + fetchErr.message });
        }
      }

      case 'getUpdates': {
        const manifest = getServerUpdateManifest();
        return res.json({ ok: true, ...manifest });
      }

      default:
        return res.status(400).json({ ok: false, error: `알 수 없는 액션입니다: ${action}` });
    }
  } catch (err) {
    console.error(`API Error [${action}]:`, err);
    if (isQuotaOrTimeoutError(err)) {
      circuitBreaker.trip(err);
      if (action === 'getAllData') {
        await ensureServerCacheSeeded();
        return res.json(getAllDataFromServerCache());
      }
      if (action === 'listUsers') {
        await ensureServerCacheSeeded();
        return res.json({ ok: true, users: Object.values(serverCache.users).map(sanitizeUserForClient), _engine: 'pdp-server-db' });
      }
    }
    return res.status(500).json({ ok: false, error: err.message || '서버 처리 중 오류가 발생했습니다.' });
  }
}

// Dedicated Unlimited Server DB Engine endpoints (/api/pdp & /api/pdp/:action) + legacy /api
app.post('/api/pdp', handleApiRequest);
app.post('/api/pdp/:action', handleApiRequest);
app.post('/api', handleApiRequest);
app.post('/', handleApiRequest);
app.post('/__cookie_check.html', handleApiRequest);
app.post('/warmup.html', handleApiRequest);

// Safety redirect for cookie check GET requests
app.get('/__cookie_check.html', (req, res) => {
  const returnUrl = req.query.return_url || '/';
  res.redirect(302, returnUrl);
});

// API fallback for undefined API routes to ensure JSON response instead of HTML
app.all('/api*', (req, res) => {
  res.status(404).json({ ok: false, error: `API 엔드포인트를 찾을 수 없습니다: ${req.method} ${req.originalUrl}` });
});

// SPA fallback to index.html for page routes (always no-store so updates take effect immediately)
app.get('*', (req, res) => {
  res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  res.sendFile(path.join(__dirname, 'index.html'));
});

// Global Express error handler to prevent HTML error responses
app.use((err, req, res, next) => {
  console.error('Express Server Error:', err);
  if (res.headersSent) return next(err);
  res.status(err.status || 500).json({
    ok: false,
    error: err.message || '서버 처리 중 오류가 발생했습니다.'
  });
});

if (!process.env.VERCEL) {
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Server running on http://0.0.0.0:${PORT}`);
  });
}

export default app;
