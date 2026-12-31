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
  deleteField,
  limit,
  onSnapshot,
  setLogLevel
} from 'firebase/firestore';
import { GoogleGenAI } from '@google/genai';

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

// ============================================================================
// 🛡️ Firestore Quota Exceeded Circuit Breaker + Timeout + Local Cache Fallback
// ============================================================================
const SERVER_CACHE_FILE = '/tmp/fcseoul_server_cache.json';
const SEED_CACHE_FILE = path.join(__dirname, 'server_seed_cache.json');
const UPLOADS_DB_DIR = path.join(__dirname, 'uploads_db');
try {
  if (!fs.existsSync(UPLOADS_DB_DIR)) fs.mkdirSync(UPLOADS_DB_DIR, { recursive: true });
} catch (e) {}

const CIRCUIT_COOLDOWN_MS = 10 * 60 * 1000; // 10 minutes cooldown when quota exceeded or offline
const WARM_SYNC_COOLDOWN_MS = 10 * 60 * 1000; // 10 minutes cooldown when server data exists
const COLD_SYNC_COOLDOWN_MS = 90 * 1000; // 90 seconds cooldown when server data is cold/empty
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
  remainingSec() {
    if (!this.check()) return 0;
    return Math.max(0, Math.ceil((CIRCUIT_COOLDOWN_MS - (Date.now() - this.openedAt)) / 1000));
  },
  trip(err) {
    const msg = String(err?.message || err?.code || err || '');
    const wasOpen = this.isOpen;
    this.isOpen = true;
    this.openedAt = Date.now();
    this.reason = msg;
    if (!wasOpen) {
      console.warn(`[CircuitBreaker] OPENED for ${CIRCUIT_COOLDOWN_MS / 1000}s due to: ${msg}`);
    }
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
    code.includes('econnreset') ||
    code.includes('enotfound') ||
    code.includes('etimedout') ||
    msg.includes('quota exceeded') ||
    msg.includes('resource-exhausted') ||
    msg.includes('firestore_timeout') ||
    msg.includes('firestore_circuit_open') ||
    msg.includes('fetch failed') ||
    msg.includes('network') ||
    msg.includes('offline') ||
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

// Persistent Server DB Engine (In-Memory + Disk Seed Cache + uploads_db + pendingFirestore Queue)
const serverCache = {
  users: {},
  entries: {},
  diaries: {},
  matchEvaluations: {},
  bugReports: {},
  aiEvaluations: {},
  files: {},
  pendingFirestore: {},
  digests: {},
  lastGetAllAt: 0,
  lastListUsersAt: 0,
  lastBulkSyncAt: 0
};

let geminiClient = null;
function getGeminiClient() {
  const apiKey = String(process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;
  if (!geminiClient) {
    geminiClient = new GoogleGenAI({
      apiKey,
      httpOptions: { headers: { 'User-Agent': 'aistudio-build' } }
    });
  }
  return geminiClient;
}

const aiGenerationJobs = new Map();
const AI_JOB_TTL_MS = 30 * 60 * 1000;

function cleanupAiGenerationJobs() {
  const now = Date.now();
  for (const [jid, job] of aiGenerationJobs.entries()) {
    if (!job || now - job.createdAt > AI_JOB_TTL_MS) {
      aiGenerationJobs.delete(jid);
    }
  }
}

async function syncPlayerRecordsFromFirestore(playerId) {
  if (!playerId || circuitBreaker.check()) return;
  try {
    let changed = false;
    const tasks = [
      fsOp(getDocs(query(collection(db, 'entries'), where('playerId', '==', playerId))), 2500)
        .then(snap => {
          snap.forEach(d => {
            const item = d.data();
            if (item && item.playerId) {
              const eid = item.entryId || d.id;
              item.entryId = eid;
              if (item.weekStartDate) item.weekStartDate = formatDateKST(item.weekStartDate);
              serverCache.entries[eid] = item;
              changed = true;
            }
          });
        })
        .catch(() => {}),
      fsOp(getDocs(query(collection(db, 'matchEvaluations'), where('playerId', '==', playerId))), 2500)
        .then(snap => {
          snap.forEach(d => {
            const item = d.data();
            if (item && item.playerId) {
              const mid = item.id || item.matchId || d.id;
              item.id = mid;
              item.matchId = mid;
              if (item.matchDate) item.matchDate = formatDateKST(item.matchDate);
              serverCache.matchEvaluations[mid] = item;
              changed = true;
            }
          });
        })
        .catch(() => {})
    ];
    if (!serverCache.users[playerId]) {
      tasks.push(
        fsOp(getDoc(doc(db, 'users', playerId)), 2000)
          .then(snap => {
            if (snap.exists()) {
              const u = snap.data();
              serverCache.users[playerId] = { ...u, id: u.id || playerId };
              changed = true;
            }
          })
          .catch(() => {})
      );
    }
    await Promise.all(tasks);
    if (changed) persistServerCacheToDisk();
  } catch (e) {}
}

async function executePlayerAiPlanGeneration({ ai, playerId, aggregated, requestedBy, modelMode = 'fast' }) {
  const isDeepMode = String(modelMode || '').trim() === 'deep';
  const modelName = isDeepMode ? 'gemini-helium' : 'gemini-3.5-flash-lite';
  const thinkingLevel = isDeepMode ? 'low' : 'minimal';
  const modelLabel = isDeepMode ? 'Gemini AI 정밀 분석 (Helium)' : 'Gemini AI 빠른 분석 (Flash-Lite)';

  const aiSchema = {
    type: 'object',
    properties: {
      summary: { type: 'string', description: '선수의 주기화 훈련 수치와 경기 평가 지표를 종합한 2~4문장의 핵심 진단 요약' },
      strengths: {
        type: 'array',
        items: { type: 'string' },
        description: '실제 데이터 수치와 피드백에 근거한 강점 2~4개'
      },
      improvements: {
        type: 'array',
        items: { type: 'string' },
        description: '보완이 필요한 부분 2~4개'
      },
      direction: { type: 'string', description: '다음 훈련 바퀴 및 경기에서 집중해야 할 구체적인 발전 방향성 (2~3문장)' },
      recommendedGoals: {
        type: 'object',
        properties: {
          cycleType: { type: 'string', enum: ['pass', 'touch', 'dribble'], description: '다음 바퀴에서 가장 우선 추천하는 주기화 유형' },
          weekLabel: { type: 'string', description: '추천 다음 바퀴 라벨 (예: 다음 바퀴 집중 목표)' },
          weeklyTargets: {
            type: 'array',
            items: { type: 'string' },
            description: '해당 주기화 유형의 1주차~5주차별 구체적 훈련 목표 5개'
          },
          matchIdpGoal: { type: 'string', description: '다음 경기 평가에 바로 적용할 IDP 개인 목표 1~2문장' }
        },
        required: ['cycleType', 'weekLabel', 'weeklyTargets', 'matchIdpGoal']
      },
      coachNote: { type: 'string', description: '지도자가 선수 면담·피드백 시 참고할 질문 답변 포인트 또는 코칭 메모' }
    },
    required: ['summary', 'strengths', 'improvements', 'direction', 'recommendedGoals', 'coachNote']
  };

  const systemInstruction = [
    '당신은 FC서울 U13 유소년 아카데미 수석 지도자를 보조하는 퍼포먼스 분석가입니다.',
    '반드시 제공된 JSON 데이터(주기화 훈련 일지: 패스/터치/드리블 주차별 시도·성공 횟수와 요일별 작성 목표 전체, 훈련 상태[부상/휴식/헬스장], 선수 질문사항 전체, 선수 소감·지도자 피드백 전문, 경기 평가: 출전시간·포지션·주기화 주제·IDP 목표·성공률·자가/지도자 피드백 전문)에만 근거하여 한국어로 분석하세요.',
    '선택한 기간 내 모든 작성 글(allEntriesWritten, allMatchesWritten)을 빠짐없이 읽고, 수치 변화와 선수가 직접 적은 목표·질문·소감 및 지도자 피드백의 맥락을 함께 연결해 해석하세요.',
    '포토 일지(diaries)는 분석 범위에서 제외되었으므로 언급하지 마세요. 데이터에 없는 경기, 수치, 부상, 습관을 지어내지 마세요.',
    '모든 문장은 U13 유소년 선수와 지도자가 즉시 이해하고 훈련장에 바로 적용할 수 있도록 구체적이고 간결하게 작성하세요.',
    'recommendedGoals.weeklyTargets는 반드시 5개 요소(1주차~5주차 순서)로 작성하세요.'
  ].join(' ');

  const userPrompt = [
    `선수명: ${aggregated.playerName} (${aggregated.periodLabel})`,
    '아래 훈련·경기 수치 및 선택 기간 내 작성된 모든 글 전문을 종합 분석하여 종합 평가와 다음 주기화/경기 목표 초안을 JSON으로 생성해주세요.',
    JSON.stringify(aggregated.promptDigest)
  ].join('\n\n');

  try {
    const interaction = await ai.interactions.create({
      model: modelName,
      input: userPrompt,
      system_instruction: systemInstruction,
      generation_config: { thinking_level: thinkingLevel },
      store: false,
      response_format: {
        type: 'text',
        mime_type: 'application/json',
        schema: aiSchema
      }
    });

    let rawText = String(interaction?.output_text || '').trim();
    if (!rawText && Array.isArray(interaction?.steps)) {
      rawText = interaction.steps
        .filter(s => s && s.type === 'model_output')
        .map(s => (typeof s.text === 'string' ? s.text : ''))
        .join('')
        .trim();
    }
    const cleanedText = rawText.replace(/^```json\s*/i, '').replace(/```$/i, '').trim();
    const parsed = JSON.parse(cleanedText);

    const recommendedGoals = normalizeAiRecommendedGoals(parsed?.recommendedGoals);
    const nowIso = new Date().toISOString();
    const evalId = `aieval_${sanitizeFileId(playerId)}_${Date.now()}`;
    const record = {
      evalId,
      playerId,
      playerName: aggregated.playerName,
      periodKey: aggregated.periodKey,
      periodLabel: aggregated.periodLabel,
      status: 'draft',
      summary: String(parsed?.summary || '').trim(),
      strengths: Array.isArray(parsed?.strengths) ? parsed.strengths.map(s => String(s || '').trim()).filter(Boolean) : [],
      improvements: Array.isArray(parsed?.improvements) ? parsed.improvements.map(s => String(s || '').trim()).filter(Boolean) : [],
      direction: String(parsed?.direction || '').trim(),
      recommendedGoals,
      coachNote: String(parsed?.coachNote || '').trim(),
      engine: modelName,
      modelLabel,
      metricsSnapshot: aggregated.metricsSnapshot,
      generatedAt: nowIso,
      generatedBy: requestedBy,
      reviewedBy: '',
      publishedAt: '',
      updatedAt: nowIso
    };

    serverCache.aiEvaluations[evalId] = record;
    persistServerCacheToDisk();
    syncDocToFirestore('aiEvaluations', evalId, 'upsert');

    return { ok: true, evaluation: record };
  } catch (aiErr) {
    console.error('[AI Generate Error]', aiErr);
    const rawMsg = String(aiErr?.message || aiErr || 'AI 분석 요청 실패');
    const lower = rawMsg.toLowerCase();
    let code = 'AI_GENERATION_FAILED';
    let friendly = `AI 분석 생성 중 오류가 발생했습니다: ${rawMsg}`;
    if (lower.includes('api key') || lower.includes('api_key') || lower.includes('unauthenticated')) {
      code = 'AI_KEY_MISSING';
      friendly = '서버 Gemini API 키 인증에 실패했습니다. 키 설정을 확인해주세요.';
    } else if (lower.includes('429') || lower.includes('quota') || lower.includes('rate')) {
      code = 'AI_RATE_LIMIT';
      friendly = 'AI 요청 한도(또는 일시적 호출량 제한)에 도달했습니다. 잠시 후 [다시 시도]를 눌러주세요.';
    } else if (lower.includes('timeout') || lower.includes('abort')) {
      code = 'AI_TIMEOUT';
      friendly = 'AI 모델 응답이 지연되어 시간 초과되었습니다. [다시 시도]를 눌러주세요.';
    }
    return { ok: false, code, error: friendly };
  }
}

const processingFirestoreJobIds = new Set();
let firestoreAiBridgeUnsub = null;
let firestoreAiBridgeRestartTimer = null;

async function processFirestoreAiJob(jobId, rawData) {
  if (!jobId || !rawData || rawData.status !== 'pending') return;
  if (processingFirestoreJobIds.has(jobId)) return;

  const createdMs = rawData.createdAt ? new Date(rawData.createdAt).getTime() : 0;
  if (createdMs && Date.now() - createdMs > 5 * 60 * 1000) {
    try {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        errorCode: 'JOB_EXPIRED',
        error: '대기 시간이 만료된 분석 요청입니다. [다시 시도]를 눌러주세요.',
        updatedAt: new Date().toISOString()
      }), 2500);
    } catch (e) {}
    return;
  }

  processingFirestoreJobIds.add(jobId);
  try {
    await ensureServerCacheFromFirestore();
    const requesterId = String(rawData.requesterId || '').trim();
    const playerId = String(rawData.playerId || '').trim();
    const periodKey = String(rawData.periodKey || '4w').trim();
    const modelMode = String(rawData.modelMode || 'fast').trim();

    let reqUser = requesterId ? serverCache.users[requesterId] : null;
    if (!reqUser && requesterId && !circuitBreaker.check()) {
      try {
        const uSnap = await fsOp(getDoc(doc(db, 'users', requesterId)), 2000);
        if (uSnap.exists()) {
          reqUser = { ...uSnap.data(), id: requesterId };
          serverCache.users[requesterId] = reqUser;
        }
      } catch (e) {}
    }

    if (!reqUser || (reqUser.role !== 'coach' && reqUser.isAdmin !== true)) {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        errorCode: 'AUTH_REQUIRED',
        error: '지도자 또는 관리자 계정만 AI 분석을 요청할 수 있습니다.',
        updatedAt: new Date().toISOString()
      }), 2500);
      return;
    }

    await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
      status: 'running',
      stage: '대상 선수의 최신 훈련·경기 기록을 동기화하고 있습니다...',
      updatedAt: new Date().toISOString()
    }), 2500);

    await syncPlayerRecordsFromFirestore(playerId);

    if (!playerId || !serverCache.users[playerId]) {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        errorCode: 'PLAYER_NOT_FOUND',
        error: '분석할 선수를 찾을 수 없습니다.',
        updatedAt: new Date().toISOString()
      }), 2500);
      return;
    }

    const aggregated = aggregatePlayerTrainingAndMatchData(playerId, periodKey);
    if (aggregated.totalRecords === 0) {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        errorCode: 'NO_DATA',
        error: `${aggregated.periodLabel} 구간에 분석할 주기화 일지나 경기 평가가 없습니다. 분석 기간을 "전체 기록"으로 변경하거나 기록 입력 후 다시 시도해주세요.`,
        updatedAt: new Date().toISOString()
      }), 2500);
      return;
    }

    const ai = getGeminiClient();
    if (!ai) {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        errorCode: 'AI_KEY_MISSING',
        error: '서버에 Gemini API 키(GEMINI_API_KEY)가 설정되지 않았습니다.',
        updatedAt: new Date().toISOString()
      }), 2500);
      return;
    }

    await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
      stage: 'AI가 훈련·경기 수치와 작성 글을 종합 분석 중입니다...',
      updatedAt: new Date().toISOString()
    }), 2000).catch(() => {});

    const result = await executePlayerAiPlanGeneration({
      ai,
      playerId,
      aggregated,
      requestedBy: requesterId,
      modelMode
    });

    if (result.ok && result.evaluation) {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'completed',
        stage: '분석 완료',
        evaluation: result.evaluation,
        updatedAt: new Date().toISOString()
      }), 3000);
    } else {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        stage: '분석 실패',
        errorCode: result.code || 'AI_GENERATION_FAILED',
        error: result.error || 'AI 분석 생성에 실패했습니다.',
        updatedAt: new Date().toISOString()
      }), 3000);
    }
  } catch (err) {
    console.warn('[FirestoreAiBridge] Job error:', jobId, err?.message || err);
    try {
      await fsOp(updateDoc(doc(db, 'aiJobs', jobId), {
        status: 'failed',
        stage: '분석 실패',
        errorCode: 'BRIDGE_ERROR',
        error: err?.message || 'AI 분석 처리 중 오류가 발생했습니다.',
        updatedAt: new Date().toISOString()
      }), 2500);
    } catch (e) {}
  } finally {
    setTimeout(() => processingFirestoreJobIds.delete(jobId), 5000);
  }
}

function startFirestoreAiJobBridge() {
  if (firestoreAiBridgeRestartTimer) {
    clearTimeout(firestoreAiBridgeRestartTimer);
    firestoreAiBridgeRestartTimer = null;
  }
  if (typeof firestoreAiBridgeUnsub === 'function') {
    try { firestoreAiBridgeUnsub(); } catch (e) {}
    firestoreAiBridgeUnsub = null;
  }
  try {
    const q = query(collection(db, 'aiJobs'), where('status', '==', 'pending'));
    firestoreAiBridgeUnsub = onSnapshot(
      q,
      (snap) => {
        snap.docChanges().forEach(change => {
          if (change.type === 'added' || change.type === 'modified') {
            processFirestoreAiJob(change.doc.id, change.doc.data());
          }
        });
      },
      (err) => {
        console.warn('[FirestoreAiBridge] Snapshot listener reconnecting in 30s:', err?.code || err?.message || err);
        firestoreAiBridgeRestartTimer = setTimeout(startFirestoreAiJobBridge, 30000);
      }
    );
  } catch (e) {
    console.warn('[FirestoreAiBridge] Init failed:', e?.message || e);
    firestoreAiBridgeRestartTimer = setTimeout(startFirestoreAiJobBridge, 30000);
  }
}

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
  serverCache.files[fileId] = fileRecord;
  syncDocToFirestore('files', fileId, 'upsert', fileRecord);
  return `/api/files/${fileId}`;
}

function computeContentDigest(obj) {
  if (obj === null || obj === undefined) return '';
  try {
    const stripVolatile = (val) => {
      if (Array.isArray(val)) return val.map(stripVolatile);
      if (val && typeof val === 'object') {
        const out = {};
        Object.keys(val).sort().forEach(k => {
          if (k === 'updatedAt' || k === 'createdAt' || k === 'importedAt' || k === '_engine' || k === '_fromCache' || k === '_unlimited' || k === 'localOnly') return;
          out[k] = stripVolatile(val[k]);
        });
        return out;
      }
      return val;
    };
    const str = JSON.stringify(stripVolatile(obj));
    return crypto.createHash('sha1').update(str).digest('hex');
  } catch (e) {
    return String(Date.now());
  }
}

function getServerCollectionBucket(col) {
  if (col === 'users') return serverCache.users;
  if (col === 'entries') return serverCache.entries;
  if (col === 'diaries') return serverCache.diaries;
  if (col === 'matchEvaluations') return serverCache.matchEvaluations;
  if (col === 'bugReports') return serverCache.bugReports;
  if (col === 'aiEvaluations') return serverCache.aiEvaluations;
  if (col === 'files') return serverCache.files;
  return null;
}

function resolveServerDocForSync(col, docId) {
  if (col === 'files') {
    return serverCache.files[docId] || getSavedFileFromDisk(docId) || null;
  }
  const bucket = getServerCollectionBucket(col);
  return bucket ? (bucket[docId] || null) : null;
}

function enqueueServerPending(col, docId, op = 'upsert', reason = '', partialData = null) {
  if (!col || !docId) return;
  const key = `${col}:${docId}`;
  serverCache.pendingFirestore[key] = {
    key,
    col,
    docId: String(docId),
    op: op === 'delete' ? 'delete' : 'upsert',
    partialData: partialData || null,
    updatedAt: new Date().toISOString(),
    reason: String(reason || '').slice(0, 180)
  };
  persistServerCacheToDisk();
}

function getServerSyncStatusSnapshot() {
  const pendingItems = Object.values(serverCache.pendingFirestore || {});
  const hasData = Object.keys(serverCache.users).length > 0 || Object.keys(serverCache.entries).length > 0;
  return {
    ok: true,
    pendingCount: pendingItems.length,
    pendingKeys: pendingItems.map(item => item.key),
    circuitOpen: circuitBreaker.check(),
    cooldownRemainingSec: circuitBreaker.remainingSec(),
    hasData,
    counts: {
      users: Object.keys(serverCache.users).length,
      entries: Object.keys(serverCache.entries).length,
      diaries: Object.keys(serverCache.diaries).length,
      matches: Object.keys(serverCache.matchEvaluations).length,
      bugReports: Object.keys(serverCache.bugReports).length,
      aiEvaluations: Object.keys(serverCache.aiEvaluations).length
    }
  };
}

function syncDocToFirestore(col, docId, op = 'upsert', partialData = null, options = {}) {
  if (!col || !docId) return;
  const cleanId = String(docId);
  const key = `${col}:${cleanId}`;
  const isDelete = op === 'delete';
  const fullRecord = !isDelete ? resolveServerDocForSync(col, cleanId) : null;
  const writeData = isDelete ? null : (fullRecord || partialData);

  if (!isDelete && !writeData) return;

  if (!isDelete && !options.force && !partialData) {
    const nextDigest = computeContentDigest(writeData);
    if (nextDigest && serverCache.digests[key] === nextDigest && !serverCache.pendingFirestore[key]) {
      return;
    }
  }

  if (circuitBreaker.check()) {
    enqueueServerPending(col, cleanId, op, circuitBreaker.reason || 'CIRCUIT_OPEN', partialData);
    return;
  }

  const targetRef = doc(db, col, cleanId);
  const fsPromise = isDelete
    ? deleteDoc(targetRef)
    : setDoc(targetRef, partialData ? { ...partialData } : { ...writeData }, { merge: true });

  fsOp(fsPromise, 3000)
    .then(() => {
      if (serverCache.pendingFirestore[key]) {
        delete serverCache.pendingFirestore[key];
      }
      if (isDelete) {
        delete serverCache.digests[key];
      } else if (fullRecord) {
        serverCache.digests[key] = computeContentDigest(fullRecord);
      }
      persistServerCacheToDisk();
    })
    .catch((err) => {
      enqueueServerPending(col, cleanId, op, err?.message || err?.code || 'WRITE_FAILED', partialData);
    });
}

let serverFlushPromise = null;
async function flushServerPendingFirestore() {
  const keys = Object.keys(serverCache.pendingFirestore || {});
  if (keys.length === 0) return { flushed: 0, remaining: 0, skipped: false };
  if (circuitBreaker.check()) return { flushed: 0, remaining: keys.length, skipped: true };
  if (serverFlushPromise) return serverFlushPromise;

  serverFlushPromise = (async () => {
    let flushed = 0;
    for (const key of keys) {
      if (circuitBreaker.check()) break;
      const item = serverCache.pendingFirestore[key];
      if (!item || !item.col || !item.docId) {
        delete serverCache.pendingFirestore[key];
        continue;
      }
      try {
        const targetRef = doc(db, item.col, item.docId);
        if (item.op === 'delete') {
          await fsOp(deleteDoc(targetRef), 3000);
          delete serverCache.digests[key];
        } else {
          const freshRecord = resolveServerDocForSync(item.col, item.docId);
          const payloadData = freshRecord || item.partialData;
          if (!payloadData) {
            delete serverCache.pendingFirestore[key];
            continue;
          }
          await fsOp(setDoc(targetRef, { ...payloadData }, { merge: true }), 3000);
          if (freshRecord) {
            serverCache.digests[key] = computeContentDigest(freshRecord);
          }
        }
        delete serverCache.pendingFirestore[key];
        flushed++;
      } catch (err) {
        item.reason = String(err?.message || err?.code || 'FLUSH_FAILED').slice(0, 180);
        item.failedAt = new Date().toISOString();
        if (isQuotaOrTimeoutError(err)) break;
      }
    }
    persistServerCacheToDisk();
    return {
      flushed,
      remaining: Object.keys(serverCache.pendingFirestore || {}).length,
      skipped: circuitBreaker.check()
    };
  })().finally(() => {
    serverFlushPromise = null;
  });

  return serverFlushPromise;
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
          if (parsed.aiEvaluations) serverCache.aiEvaluations = { ...serverCache.aiEvaluations, ...parsed.aiEvaluations };
          if (parsed.pendingFirestore && typeof parsed.pendingFirestore === 'object') {
            serverCache.pendingFirestore = { ...serverCache.pendingFirestore, ...parsed.pendingFirestore };
          }
          if (parsed.digests && typeof parsed.digests === 'object') {
            serverCache.digests = { ...serverCache.digests, ...parsed.digests };
          }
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
        aiEvaluations: serverCache.aiEvaluations,
        pendingFirestore: serverCache.pendingFirestore,
        digests: serverCache.digests,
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

let firestoreSeedPromise = null;
async function ensureServerCacheFromFirestore(forceRefresh = false) {
  const hasUsers = Object.keys(serverCache.users).length > 0;
  const hasEntries = Object.keys(serverCache.entries).length > 0;
  const hasWarmData = hasUsers && hasEntries;
  if (!forceRefresh && hasWarmData) return;

  const elapsed = Date.now() - (serverCache.lastBulkSyncAt || 0);
  const cooldownMs = hasWarmData ? WARM_SYNC_COOLDOWN_MS : COLD_SYNC_COOLDOWN_MS;
  if (!forceRefresh && elapsed < cooldownMs) return;
  if (circuitBreaker.check()) return;
  if (firestoreSeedPromise) return firestoreSeedPromise;
  firestoreSeedPromise = (async () => {
    serverCache.lastBulkSyncAt = Date.now();
    try {
      const [usersRes, entriesRes, matchesRes, aiRes] = await Promise.allSettled([
        fsOp(getDocs(query(collection(db, 'users'), limit(250))), 2600),
        fsOp(getDocs(query(collection(db, 'entries'), limit(500))), 2600),
        fsOp(getDocs(query(collection(db, 'matchEvaluations'), limit(300))), 2600),
        fsOp(getDocs(query(collection(db, 'aiEvaluations'), limit(200))), 2600)
      ]);
      if (usersRes.status === 'fulfilled') {
        usersRes.value.forEach(d => {
          const u = d.data();
          if (u && (u.id || d.id)) {
            const uid = String(u.id || d.id);
            const pendingKey = `users:${uid}`;
            if (!serverCache.pendingFirestore[pendingKey]) {
              serverCache.users[uid] = { ...(serverCache.users[uid] || {}), ...u, id: uid };
              serverCache.digests[pendingKey] = computeContentDigest(serverCache.users[uid]);
            }
          }
        });
      }
      if (entriesRes.status === 'fulfilled') {
        entriesRes.value.forEach(d => {
          const e = d.data();
          if (e && (e.entryId || d.id)) {
            const eid = String(e.entryId || d.id);
            const pendingKey = `entries:${eid}`;
            if (!serverCache.pendingFirestore[pendingKey]) {
              if (e.weekStartDate) e.weekStartDate = formatDateKST(e.weekStartDate);
              serverCache.entries[eid] = { ...e, entryId: eid };
              serverCache.digests[pendingKey] = computeContentDigest(serverCache.entries[eid]);
            }
          }
        });
      }
      if (matchesRes.status === 'fulfilled') {
        matchesRes.value.forEach(d => {
          const m = d.data();
          if (m && (m.matchId || m.id || d.id)) {
            const mid = String(m.matchId || m.id || d.id);
            const pendingKey = `matchEvaluations:${mid}`;
            if (!serverCache.pendingFirestore[pendingKey]) {
              if (m.matchDate) m.matchDate = formatDateKST(m.matchDate);
              serverCache.matchEvaluations[mid] = { ...m, matchId: mid, id: mid };
              serverCache.digests[pendingKey] = computeContentDigest(serverCache.matchEvaluations[mid]);
            }
          }
        });
      }
      if (aiRes.status === 'fulfilled') {
        aiRes.value.forEach(d => {
          const ev = d.data();
          if (ev && (ev.evalId || d.id)) {
            const eid = String(ev.evalId || d.id);
            const pendingKey = `aiEvaluations:${eid}`;
            if (!serverCache.pendingFirestore[pendingKey]) {
              serverCache.aiEvaluations[eid] = { ...ev, evalId: eid };
              serverCache.digests[pendingKey] = computeContentDigest(serverCache.aiEvaluations[eid]);
            }
          }
        });
      }
      persistServerCacheToDisk();
      console.log(`[ServerCache] Synced from Firestore (users: ${Object.keys(serverCache.users).length}, entries: ${Object.keys(serverCache.entries).length}, matches: ${Object.keys(serverCache.matchEvaluations).length}).`);
    } catch (e) {
      console.warn('[ServerCache] Firestore seed skipped:', e.message);
    } finally {
      firestoreSeedPromise = null;
    }
  })();
  return firestoreSeedPromise;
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
  if (origin && /^https?:\/\/(localhost(:\d+)?|127\.0\.0\.1(:\d+)?|[^/]+\.(run\.app|github\.io|vercel\.app|pages\.dev|netlify\.app|web\.app))$/i.test(origin)) {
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

app.get('/api/pdp/syncStatus', (req, res) => {
  res.json(getServerSyncStatusSnapshot());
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
      matches: Object.keys(serverCache.matchEvaluations).length,
      pendingFirestore: Object.keys(serverCache.pendingFirestore).length
    });
    await ensureServerCacheFromFirestore();
    if (Object.keys(serverCache.pendingFirestore).length > 0 && !circuitBreaker.check()) {
      await flushServerPendingFirestore();
    }
  } catch (err) {
    console.warn('[Firebase] Database connection notice:', err.message);
  }
}
initDatabase().catch(err => console.warn('[Firebase init warning]', err));

// Background auto-recovery flush every 60s when circuit breaker closes
setInterval(() => {
  if (Object.keys(serverCache.pendingFirestore || {}).length > 0 && !circuitBreaker.check()) {
    flushServerPendingFirestore().catch(() => {});
  }
}, 60 * 1000);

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

function requireCoachSession(req, res) {
  const session = getAuthenticatedSession(req);
  if (!session || (session.user.role !== 'coach' && session.user.isAdmin !== true)) {
    res.json({
      ok: false,
      code: 'AUTH_REQUIRED',
      error: '지도자 본인 확인이 필요합니다. 비밀번호를 다시 확인해주세요.'
    });
    return null;
  }
  return session;
}

function normalizeAiRecommendedGoals(rawGoals) {
  const g = rawGoals && typeof rawGoals === 'object' ? rawGoals : {};
  const cycleType = ['pass', 'touch', 'dribble'].includes(g.cycleType) ? g.cycleType : 'pass';
  const rawTargets = Array.isArray(g.weeklyTargets)
    ? g.weeklyTargets.map(v => String(v || '').trim())
    : [];
  return {
    cycleType,
    weekLabel: String(g.weekLabel || '다음 바퀴 집중 목표').trim() || '다음 바퀴 집중 목표',
    weeklyTargets: [0, 1, 2, 3, 4].map(i => rawTargets[i] || ''),
    matchIdpGoal: String(g.matchIdpGoal || '').trim()
  };
}

function sortAiEvaluationsDesc(list) {
  return [...(list || [])].sort(
    (a, b) => new Date(b?.updatedAt || b?.publishedAt || b?.generatedAt || 0) - new Date(a?.updatedAt || a?.publishedAt || a?.generatedAt || 0)
  );
}

const CYCLE_META = {
  pass: {
    title: '패스 주기화',
    categories: [
      '1주차. 상황인지 후 패스 연결',
      '2주차. 볼 소유를 위한 패스선택',
      '3주차. 공격적인 패스선택,움직임 (전진)',
      '4주차. 전진하기 위한 도전적인 패스,움직임(전진)',
      '5주차. 공수전환 시도 & 협력수비'
    ]
  },
  touch: {
    title: '터치 주기화',
    categories: [
      '1주차. 목적이 있는 터치 (공간,수비위치) 넓이',
      '2주차. 상황인지 볼소유를 위한 (소유) 터치',
      '3주차. 터치의 방향성 (공격적) (전진)',
      '4주차. 득점을 위한 터치 (터치)',
      '5주차. 1대1,2대2 수비'
    ]
  },
  dribble: {
    title: '드리블 주기화',
    categories: [
      '1주차. 상황인지 + 속도변화 (소유)',
      '2주차. 볼소유를 위한 드리블 (소유)',
      '3주차. 도전적인 드리블 + 슈팅 (전진)',
      '4주차. 전진적인 드리블 + 득점 (전진)',
      '5주차. 2대2, 3대2 수비'
    ]
  }
};

const STANDARD_ENTRY_DAYS = ['월', '화', '수', '목', '금', '토', '경기'];
const DAY_STATUS_LABELS = { gym: '헬스장', rest: '휴식', injury: '부상' };

function getOrderedEntryDays(en) {
  const set = new Set(STANDARD_ENTRY_DAYS);
  if (en && en.goals && typeof en.goals === 'object') Object.keys(en.goals).forEach(k => set.add(k));
  if (en && en.dayStatus && typeof en.dayStatus === 'object') Object.keys(en.dayStatus).forEach(k => set.add(k));
  return Array.from(set);
}

function aggregatePlayerTrainingAndMatchData(playerId, periodKey = '4w') {
  const validPeriod = periodKey === '8w' ? '8w' : (periodKey === 'all' ? 'all' : '4w');
  const periodLabel = validPeriod === '8w' ? '최근 8주' : (validPeriod === 'all' ? '전체 기록' : '최근 4주');
  const daysBack = validPeriod === '8w' ? 56 : (validPeriod === '4w' ? 28 : 0);
  const cutoffDate = daysBack > 0 ? formatDateKST(new Date(Date.now() - daysBack * 86400000)) : '';

  const user = serverCache.users[playerId] || { id: playerId, name: playerId, cohort: '', position: '', memo: '' };
  const playerEntries = Object.values(serverCache.entries)
    .filter(e => {
      if (!e || e.playerId !== playerId) return false;
      const d = formatDateKST(e.weekStartDate || '');
      if (cutoffDate && d && d < cutoffDate) return false;
      return true;
    })
    .map(e => ({ ...e, weekStartDate: formatDateKST(e.weekStartDate || '') }))
    .sort((a, b) => String(a.weekStartDate).localeCompare(String(b.weekStartDate)));

  const playerMatches = Object.values(serverCache.matchEvaluations)
    .filter(m => {
      if (!m || m.playerId !== playerId) return false;
      const d = formatDateKST(m.matchDate || '');
      if (cutoffDate && d && d < cutoffDate) return false;
      return true;
    })
    .map(m => ({ ...m, matchDate: formatDateKST(m.matchDate || '') }))
    .sort((a, b) => String(b.matchDate || b.createdAt || '').localeCompare(String(a.matchDate || a.createdAt || '')));

  const cycleSummary = {};
  const allQuestions = [];

  for (const type of ['pass', 'touch', 'dribble']) {
    const meta = CYCLE_META[type];
    const list = playerEntries.filter(e => (e.type || 'pass') === type);
    const catTotals = meta.categories.map(() => ({ attSum: 0, sucSum: 0, n: 0 }));
    let totalAtt = 0;
    let totalSuc = 0;
    let entryMetricCount = 0;
    const rateSeries = [];

    list.forEach(en => {
      const pScores = Array.isArray(en.playerScores) ? en.playerScores : [];
      const cScores = Array.isArray(en.coachScores) ? en.coachScores : [];
      let rowAtt = 0;
      let rowSuc = 0;
      let rowN = 0;
      for (let i = 0; i < 5; i++) {
        const a = Number(pScores[i]) || 0;
        const s = Number(cScores[i]) || 0;
        if (a > 0 || s > 0) {
          catTotals[i].attSum += a;
          catTotals[i].sucSum += s;
          catTotals[i].n += 1;
          rowAtt += a;
          rowSuc += s;
          rowN += 1;
        }
      }
      if (rowN > 0) {
        totalAtt += rowAtt / rowN;
        totalSuc += rowSuc / rowN;
        entryMetricCount += 1;
        const rate = rowAtt > 0 ? Math.round((rowSuc / rowAtt) * 1000) / 10 : 0;
        rateSeries.push({ label: en.weekLabel || en.weekStartDate, date: en.weekStartDate, rate });
      }
      if (Array.isArray(en.playerQuestions)) {
        en.playerQuestions.forEach((q, idx) => {
          const cleanQ = String(q || '').trim();
          if (cleanQ) {
            allQuestions.push({
              date: en.weekStartDate,
              type: meta.title,
              week: meta.categories[idx] || `${idx + 1}주차`,
              question: cleanQ,
              hasCoachReply: Boolean(String(en.coachFeedback || '').trim())
            });
          }
        });
      }
    });

    const avgAttempts = entryMetricCount > 0 ? Math.round((totalAtt / entryMetricCount) * 10) / 10 : 0;
    const avgSuccesses = entryMetricCount > 0 ? Math.round((totalSuc / entryMetricCount) * 10) / 10 : 0;
    const successRate = avgAttempts > 0 ? Math.round((avgSuccesses / avgAttempts) * 1000) / 10 : 0;

    const categoryBreakdown = meta.categories.map((catName, idx) => {
      const t = catTotals[idx];
      const a = t.n > 0 ? Math.round((t.attSum / t.n) * 10) / 10 : 0;
      const s = t.n > 0 ? Math.round((t.sucSum / t.n) * 10) / 10 : 0;
      const r = a > 0 ? Math.round((s / a) * 1000) / 10 : 0;
      return { week: `${idx + 1}주차`, topic: catName, avgAttempts: a, avgSuccesses: s, successRate: r };
    });

    cycleSummary[type] = {
      title: meta.title,
      entryCount: list.length,
      avgAttempts,
      avgSuccesses,
      successRate,
      latestLabel: list.length ? (list[list.length - 1].weekLabel || list[list.length - 1].weekStartDate) : '',
      earliestRate: rateSeries.length ? rateSeries[0].rate : null,
      latestRate: rateSeries.length ? rateSeries[rateSeries.length - 1].rate : null,
      categoryBreakdown
    };
  }

  let writtenEntryCount = 0;
  let writtenGoalCount = 0;
  let writtenQuestionCount = 0;
  let writtenCommentCount = 0;
  const specialStatusCounts = { injury: 0, rest: 0, gym: 0 };

  const allEntriesWritten = playerEntries.map(en => {
    const meta = CYCLE_META[en.type || 'pass'] || CYCLE_META.pass;
    const days = getOrderedEntryDays(en);
    const goals = [];
    const specialStatuses = [];

    days.forEach(day => {
      const goalArr = en.goals && Array.isArray(en.goals[day]) ? en.goals[day] : [];
      goalArr.forEach((g, idx) => {
        const clean = String(g || '').trim();
        if (clean) {
          goals.push({
            day,
            week: meta.categories[idx] || `${idx + 1}주차`,
            text: clean
          });
          writtenGoalCount += 1;
        }
      });

      const rawStatus = en.dayStatus ? en.dayStatus[day] : null;
      if (typeof rawStatus === 'string' && DAY_STATUS_LABELS[rawStatus]) {
        specialStatuses.push({ day, week: '전체', status: DAY_STATUS_LABELS[rawStatus] });
        specialStatusCounts[rawStatus] = (specialStatusCounts[rawStatus] || 0) + 1;
      } else if (Array.isArray(rawStatus)) {
        rawStatus.forEach((st, idx) => {
          if (DAY_STATUS_LABELS[st]) {
            specialStatuses.push({
              day,
              week: meta.categories[idx] || `${idx + 1}주차`,
              status: DAY_STATUS_LABELS[st]
            });
            specialStatusCounts[st] = (specialStatusCounts[st] || 0) + 1;
          }
        });
      }
    });

    const questions = [];
    if (Array.isArray(en.playerQuestions)) {
      en.playerQuestions.forEach((q, idx) => {
        const cleanQ = String(q || '').trim();
        if (cleanQ) {
          questions.push({
            week: meta.categories[idx] || `${idx + 1}주차`,
            question: cleanQ
          });
          writtenQuestionCount += 1;
        }
      });
    }

    const playerComment = String(en.playerComment || '').trim();
    const coachFeedback = String(en.coachFeedback || '').trim();
    if (playerComment) writtenCommentCount += 1;
    if (coachFeedback) writtenCommentCount += 1;

    if (goals.length || specialStatuses.length || questions.length || playerComment || coachFeedback) {
      writtenEntryCount += 1;
    }

    const pArr = Array.isArray(en.playerScores) ? en.playerScores : [];
    const cArr = Array.isArray(en.coachScores) ? en.coachScores : [];
    const pSum = pArr.reduce((a, b) => a + (Number(b) || 0), 0);
    const cSum = cArr.reduce((a, b) => a + (Number(b) || 0), 0);

    return {
      type: meta.title,
      weekStartDate: en.weekStartDate,
      weekLabel: en.weekLabel || '',
      avgAttempts: pArr.length ? Math.round((pSum / pArr.length) * 10) / 10 : 0,
      avgSuccesses: cArr.length ? Math.round((cSum / cArr.length) * 10) / 10 : 0,
      goals,
      specialStatuses,
      questions,
      playerComment,
      coachFeedback
    };
  });

  let totalPlayTime = 0;
  let playTimeCount = 0;
  let matchAttSum = 0;
  let matchSucSum = 0;
  let writtenMatchNoteCount = 0;
  const positionCounts = {};

  const allMatchesWritten = playerMatches.map(m => {
    const pt = m.playingTime !== null && m.playingTime !== undefined && m.playingTime !== '' ? Number(m.playingTime) : null;
    if (pt !== null && !Number.isNaN(pt)) {
      totalPlayTime += pt;
      playTimeCount += 1;
    }
    const att = Number(m.attempts) || 0;
    const suc = Number(m.successes) || 0;
    matchAttSum += att;
    matchSucSum += suc;
    [m.firstHalfPosition, m.secondHalfPosition].forEach(pos => {
      const clean = String(pos || '').trim();
      if (clean && clean !== '미출전') {
        positionCounts[clean] = (positionCounts[clean] || 0) + 1;
      }
    });

    const periodTopic = String(m.periodTopic || '').trim();
    const idpGoal = String(m.idpGoal || '').trim();
    const playerFeedback = String(m.playerFeedback || '').trim();
    const coachFeedback = String(m.coachFeedback || '').trim();
    if (periodTopic || idpGoal || playerFeedback || coachFeedback) {
      writtenMatchNoteCount += 1;
    }

    return {
      matchDate: m.matchDate,
      opponent: String(m.opponent || '').trim(),
      playingTime: pt,
      positions: `${m.firstHalfPosition || '미출전'}/${m.secondHalfPosition || '미출전'}`,
      periodTopic,
      idpGoal,
      attempts: att,
      successes: suc,
      successRate: att > 0 ? Math.round((suc / att) * 1000) / 10 : 0,
      playerFeedback,
      coachFeedback
    };
  });

  const avgPlayTime = playTimeCount > 0 ? Math.round((totalPlayTime / playTimeCount) * 10) / 10 : 0;
  const matchSuccessRate = matchAttSum > 0 ? Math.round((matchSucSum / matchAttSum) * 1000) / 10 : 0;

  const metricsSnapshot = {
    periodKey: validPeriod,
    periodLabel,
    cutoffDate,
    totalEntries: playerEntries.length,
    totalMatches: playerMatches.length,
    cycles: cycleSummary,
    matches: {
      count: playerMatches.length,
      avgPlayingTime: avgPlayTime,
      totalAttempts: matchAttSum,
      totalSuccesses: matchSucSum,
      successRate: matchSuccessRate,
      topPositions: Object.entries(positionCounts).sort((a, b) => b[1] - a[1]).slice(0, 4).map(([pos, cnt]) => `${pos}(${cnt}회)`)
    },
    questionCount: allQuestions.length,
    recentQuestions: allQuestions.slice(-5),
    writtenSummary: {
      writtenEntryCount,
      writtenGoalCount,
      writtenQuestionCount,
      writtenCommentCount,
      writtenMatchNoteCount,
      specialStatusCounts
    }
  };

  const promptDigest = {
    player: {
      name: user.name || playerId,
      cohort: String(user.cohort || '2026'),
      position: String(user.position || user.memo || '미지정')
    },
    analysisWindow: { periodKey: validPeriod, periodLabel, cutoffDate: cutoffDate || '전체' },
    cycleSummary,
    allEntriesWritten,
    matchSummary: metricsSnapshot.matches,
    allMatchesWritten,
    writtenSummary: metricsSnapshot.writtenSummary
  };

  return {
    periodKey: validPeriod,
    periodLabel,
    playerName: user.name || playerId,
    totalRecords: playerEntries.length + playerMatches.length,
    metricsSnapshot,
    promptDigest
  };
}

function isValidUserId(id) {
  return typeof id === 'string' && /^[a-zA-Z0-9._@-]{2,64}$/.test(id);
}

async function verifyUserPassword(user, candidatePw) {
  if (!user || !candidatePw) return false;
  return Boolean(user.isSynced && user.pw && user.pw === candidatePw);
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
    syncDocToFirestore('users', oldId, 'delete');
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
      syncDocToFirestore('entries', e.entryId, 'upsert', { playerId: finalId, playerName: e.playerName || '' });
    }
  });
  Object.values(serverCache.diaries).forEach(d => {
    if (!d || d.playerId !== oldId) return;
    d.playerId = finalId;
    if (finalName) d.playerName = finalName;
    if (d.diaryId) {
      syncDocToFirestore('diaries', d.diaryId, 'upsert', { playerId: finalId, playerName: d.playerName || '' });
    }
  });
  Object.values(serverCache.matchEvaluations).forEach(m => {
    if (!m || m.playerId !== oldId) return;
    m.playerId = finalId;
    if (finalName) m.playerName = finalName;
    const mid = m.matchId || m.id;
    if (mid) {
      syncDocToFirestore('matchEvaluations', mid, 'upsert', { playerId: finalId, playerName: m.playerName || '' });
    }
  });
  Object.values(serverCache.bugReports).forEach(r => {
    if (!r || r.userId !== oldId) return;
    r.userId = finalId;
    if (finalName) r.userName = finalName;
    if (r.id) {
      syncDocToFirestore('bugReports', r.id, 'upsert', { userId: finalId, userName: r.userName || '' });
    }
  });
  Object.values(serverCache.aiEvaluations).forEach(ev => {
    if (!ev || ev.playerId !== oldId) return;
    ev.playerId = finalId;
    if (finalName) ev.playerName = finalName;
    if (ev.evalId) {
      syncDocToFirestore('aiEvaluations', ev.evalId, 'upsert', { playerId: finalId, playerName: ev.playerName || '' });
    }
  });

  syncDocToFirestore('users', finalId, 'upsert');
  persistServerCacheToDisk();
  return user;
}

function sanitizeUserForClient(u) {
  const role = (u.isAdmin || u.role === 'coach') ? 'coach' : (u.role || 'player');
  const isCoach = role === 'coach';
  const isArchived = !isCoach && u.archived === true;
  const cohort = isCoach ? '' : (String(u.cohort || '2026').trim() || '2026');
  return {
    id: u.id,
    name: u.name,
    role,
    photo: u.photo || '',
    granted: u.granted || false,
    isAdmin: u.isAdmin || false,
    cohort,
    archived: isArchived,
    archivedYear: isArchived ? String(u.archivedYear || cohort) : '',
    archivedAt: isArchived ? (u.archivedAt || '') : '',
    memo: isCoach ? '' : String(u.memo || ''),
    position: isCoach ? '' : String(u.position || '')
  };
}

function sanitizeUserForAdmin(u) {
  return {
    ...sanitizeUserForClient(u),
    pw: u.pw || '',
    hasPw: Boolean(u.pw && u.isSynced)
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
  const aiEvaluations = sortAiEvaluationsDesc(
    Object.values(serverCache.aiEvaluations)
      .filter(ev => ev && ev.evalId)
      .map(ev => ({ ...ev }))
  );
  return {
    ok: true,
    users,
    entries,
    matches,
    diaries,
    aiEvaluations,
    syncStatus: getServerSyncStatusSnapshot(),
    _engine: 'pdp-server-db',
    _unlimited: true
  };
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
        syncDocToFirestore('users', id, 'upsert');

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 2. 로그인 (전용 서버 DB 최우선 -> 미일치 시 Firestore 단건 조회)
      case 'login': {
        const { id, pw } = payload;
        if (!id || !pw) {
          return res.json({ ok: false, error: '아이디와 비밀번호를 입력해주세요.' });
        }

        await ensureServerCacheFromFirestore();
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

        if (!user) {
          return res.json({ ok: false, error: '등록되지 않은 아이디입니다.' });
        }
        if (!user.pw || !user.isSynced) {
          return res.json({ ok: false, error: '비밀번호가 아직 설정되지 않은 계정입니다. 지도자(관리자)에게 비밀번호 초기화를 요청해주세요.' });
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

      // 3. 아이디 찾기 (전용 서버 DB 우선 -> 미발견 시 Firestore 조회)
      case 'findId': {
        const { name } = payload;
        if (!name) return res.json({ ok: false, error: '이름을 입력해주세요.' });
        await ensureServerCacheFromFirestore();

        const ids = [];
        Object.values(serverCache.users).forEach(u => {
          if (u && u.name === name && !ids.includes(u.id)) ids.push(u.id);
        });

        if (ids.length === 0 && !circuitBreaker.check()) {
          try {
            const q = query(collection(db, 'users'), where('name', '==', name), limit(20));
            const snap = await fsOp(getDocs(q), 2500);
            snap.forEach(d => {
              const u = d.data();
              if (u && (u.id || d.id)) {
                const uid = String(u.id || d.id);
                serverCache.users[uid] = { ...(serverCache.users[uid] || {}), ...u, id: uid };
                if (!ids.includes(uid)) ids.push(uid);
              }
            });
            if (ids.length > 0) persistServerCacheToDisk();
          } catch (e) {}
        }

        if (ids.length === 0) {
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
        await ensureServerCacheFromFirestore();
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
        if (!user.pw || !user.isSynced) {
          return res.json({ ok: false, error: '아직 비밀번호가 설정되지 않은 계정입니다. 지도자(관리자)에게 초기 비밀번호 설정을 요청해주세요.' });
        }

        const verified = await verifyUserPassword(user, currentPw);
        if (!verified) {
          return res.json({ ok: false, error: '현재 비밀번호가 일치하지 않습니다. 비밀번호를 잊으신 경우 관리자에게 초기화를 요청해주세요.' });
        }

        user.pw = newPw;
        user.isSynced = true;
        serverCache.users[id] = user;
        persistServerCacheToDisk();
        syncDocToFirestore('users', id, 'upsert', { pw: newPw, isSynced: true });

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 5. 사용자 목록 조회 (전용 서버 DB 즉시 응답 - 0 Firestore 읽기)
      case 'listUsers': {
        if (payload.forceRefresh || Object.keys(serverCache.users).length === 0) {
          await ensureServerCacheFromFirestore(Boolean(payload.forceRefresh));
        }
        const users = Object.values(serverCache.users).map(sanitizeUserForClient);
        return res.json({ ok: true, users, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db', _unlimited: true });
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
        syncDocToFirestore('users', targetId, 'upsert', updates);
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
        syncDocToFirestore('users', targetId, 'upsert', { granted: Boolean(granted) });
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
        syncDocToFirestore('users', userId, 'upsert', { photo: safePhoto });
        return res.json({ ok: true, photo: safePhoto, _engine: 'pdp-server-db' });
      }

      // 7-2. 본인 계정(아이디 / 비밀번호) 직접 수정 (선수·지도자 본인 확인 필수, 권한 필드 변경 불가)
      case 'updateSelfCredentials': {
        await ensureServerCacheFromFirestore();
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
          syncDocToFirestore('users', currentId, 'upsert', { pw: updatedUser.pw, isSynced: true });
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
        syncDocToFirestore('users', targetId, 'delete');
        if (deleteEntries) {
          Object.keys(serverCache.entries).forEach(k => {
            if (serverCache.entries[k]?.playerId === targetId) {
              delete serverCache.entries[k];
              syncDocToFirestore('entries', k, 'delete');
            }
          });
          Object.keys(serverCache.diaries).forEach(k => {
            if (serverCache.diaries[k]?.playerId === targetId) {
              delete serverCache.diaries[k];
              syncDocToFirestore('diaries', k, 'delete');
            }
          });
          Object.keys(serverCache.matchEvaluations).forEach(k => {
            if (serverCache.matchEvaluations[k]?.playerId === targetId) {
              delete serverCache.matchEvaluations[k];
              syncDocToFirestore('matchEvaluations', k, 'delete');
            }
          });
          Object.keys(serverCache.aiEvaluations).forEach(k => {
            if (serverCache.aiEvaluations[k]?.playerId === targetId) {
              delete serverCache.aiEvaluations[k];
              syncDocToFirestore('aiEvaluations', k, 'delete');
            }
          });
        }
        persistServerCacheToDisk();
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 8-1. ADMIN 전용 전체 계정 ID/PW 조회
      case 'adminListCredentials': {
        if (!requireAdminSession(req, res)) return;
        await ensureServerCacheFromFirestore();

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
        serverCache.users[targetId] = targetUser;
        persistServerCacheToDisk();
        syncDocToFirestore('users', targetId, 'upsert', { pw: cleanPw, isSynced: true });

        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 8-4. ADMIN 전용 체크박스 일괄 졸업(보관) / 복원 / 연도 변경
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
          syncDocToFirestore('users', id, 'upsert', updates);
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
        const isCoach = role === 'coach';
        const cohort = isCoach ? '' : (String(payload.cohort || '2027').trim() || '2027');
        const position = isCoach ? '' : String(payload.position || '').trim();
        const rawMemo = isCoach ? '' : String(payload.memo || '').trim();
        const memo = isCoach ? '' : (rawMemo || position);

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
          position,
          isSynced: true,
          createdAt: new Date().toISOString()
        };
        serverCache.users[id] = newUser;
        persistServerCacheToDisk();
        syncDocToFirestore('users', id, 'upsert');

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
        const effectiveRole = targetUser.isAdmin ? 'coach' : role;
        const isCoach = effectiveRole === 'coach';
        const cohort = isCoach ? '' : (payload.cohort !== undefined ? (String(payload.cohort).trim() || '2026') : (targetUser.cohort || '2026'));
        const position = isCoach ? '' : (payload.position !== undefined ? String(payload.position).trim() : String(targetUser.position || ''));
        const rawMemo = isCoach ? '' : (payload.memo !== undefined ? String(payload.memo).trim() : String(targetUser.memo || ''));
        const memo = isCoach ? '' : (rawMemo || position);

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
          targetUser.archivedYear = '';
          targetUser.archivedAt = '';
        } else {
          targetUser.role = role;
          if (typeof payload.granted === 'boolean') targetUser.granted = payload.granted;
          if (isCoach) {
            targetUser.archived = false;
            targetUser.archivedYear = '';
            targetUser.archivedAt = '';
          } else if (typeof payload.archived === 'boolean') {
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
        targetUser.position = position;
        targetUser.memo = memo;
        delete targetUser.originSchool;
        delete targetUser.fatherPhone;
        delete targetUser.motherPhone;
        targetUser.updatedAt = new Date().toISOString();
        if (newPw) {
          targetUser.pw = newPw;
          targetUser.isSynced = true;
        }

        const updatedUser = migrateUserId(targetId, newId, name);
        syncDocToFirestore('users', updatedUser.id, 'upsert', {
          originSchool: deleteField(),
          fatherPhone: deleteField(),
          motherPhone: deleteField()
        });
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
          await ensureServerCacheFromFirestore();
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
          await ensureServerCacheFromFirestore();
        }
        const cached = serverCache.entries[entryId];
        if (!cached) {
          return res.json({ ok: false, error: '일지를 찾을 수 없습니다.' });
        }
        return res.json({ ok: true, entry: cached, _engine: 'pdp-server-db', _unlimited: true });
      }

      // 11. 주기화 일지 저장 (0.7s localOnly 백업 또는 3s/수동 클라우드 동기화)
      case 'saveEntry': {
        const entry = payload.entry;
        if (!entry) return res.json({ ok: false, error: '저장할 일지 데이터가 없습니다.' });
        if (!entry.entryId) {
          entry.entryId = `entry_${entry.playerId}_${entry.type}_${entry.weekStartDate}_${Date.now()}`;
        }
        const key = `entries:${entry.entryId}`;
        const prev = serverCache.entries[entry.entryId];
        const prevDigest = prev ? computeContentDigest(prev) : '';
        const nextDigest = computeContentDigest(entry);
        const contentChanged = !prev || prevDigest !== nextDigest;
        if (contentChanged || !entry.updatedAt) {
          entry.updatedAt = new Date().toISOString();
        }
        serverCache.entries[entry.entryId] = entry;
        persistServerCacheToDisk();

        if (payload.localOnly === true) {
          // 0.7s 자동저장 1단계: 서버 캐시만 즉시 보관하고 미전송 대기열 표시
          if (contentChanged || !serverCache.digests[key] || serverCache.digests[key] !== nextDigest) {
            enqueueServerPending('entries', entry.entryId, 'upsert', 'LOCAL_DRAFT_BACKUP');
          }
          return res.json({
            ok: true,
            entryId: entry.entryId,
            localOnly: true,
            syncStatus: getServerSyncStatusSnapshot(),
            _engine: 'pdp-server-db'
          });
        }

        if (contentChanged || serverCache.digests[key] !== nextDigest || serverCache.pendingFirestore[key]) {
          syncDocToFirestore('entries', entry.entryId, 'upsert', null, { force: payload.forceCloudSync === true });
        }
        return res.json({
          ok: true,
          entryId: entry.entryId,
          skippedNoop: !contentChanged && serverCache.digests[key] === nextDigest && !serverCache.pendingFirestore[key],
          syncStatus: getServerSyncStatusSnapshot(),
          _engine: 'pdp-server-db'
        });
      }

      // 12. 주기화 일지 삭제
      case 'deleteEntry': {
        const { entryId } = payload;
        delete serverCache.entries[entryId];
        persistServerCacheToDisk();
        syncDocToFirestore('entries', entryId, 'delete');
        return res.json({ ok: true, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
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
        syncDocToFirestore('entries', entryId, 'upsert', updates);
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
          syncDocToFirestore('entries', id, 'upsert', updates);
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
          syncDocToFirestore('matchEvaluations', id, 'upsert', updates);
        });
        persistServerCacheToDisk();
        return res.json({ ok: true, count: matchIds.length, _engine: 'pdp-server-db' });
      }

      // 13. 포토 일지 목록 (전용 서버 DB 최우선 즉시 응답 -> 미보유 시 Firestore 단건 선수 조회)
      case 'listDiary': {
        const { playerId } = payload;
        let diary = Object.values(serverCache.diaries)
          .filter(d => d && d.playerId === playerId)
          .map(d => ({ ...d, date: d.date ? formatDateKST(d.date) : '' }));

        if (diary.length === 0 && playerId && !circuitBreaker.check()) {
          try {
            const dq = query(collection(db, 'diaries'), where('playerId', '==', String(playerId)), limit(80));
            const snap = await fsOp(getDocs(dq), 2500);
            snap.forEach(docSnap => {
              const d = docSnap.data();
              if (d) {
                const cleanDate = formatDateKST(d.date);
                const diaryId = d.diaryId || docSnap.id;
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
            if (diary.length > 0) persistServerCacheToDisk();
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
          createdAt: new Date().toISOString(),
          updatedAt: new Date().toISOString()
        };
        serverCache.diaries[diaryId] = diaryData;
        persistServerCacheToDisk();
        syncDocToFirestore('diaries', diaryId, 'upsert');
        return res.json({ ok: true, diaryId, photoUrl: safePhotoUrl, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
      }

      // 15. 포토 일지 메모 수정
      case 'updateDiaryMemo': {
        const { diaryId, memo } = payload;
        if (serverCache.diaries[diaryId]) {
          serverCache.diaries[diaryId].memo = memo;
          serverCache.diaries[diaryId].updatedAt = new Date().toISOString();
          persistServerCacheToDisk();
        }
        syncDocToFirestore('diaries', diaryId, 'upsert', { memo, updatedAt: new Date().toISOString() });
        return res.json({ ok: true, _engine: 'pdp-server-db' });
      }

      // 16. 포토 일지 삭제
      case 'deleteDiary': {
        const { diaryId } = payload;
        delete serverCache.diaries[diaryId];
        persistServerCacheToDisk();
        syncDocToFirestore('diaries', diaryId, 'delete');
        return res.json({ ok: true, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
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
        const prevMatch = serverCache.matchEvaluations[match.matchId];
        const prevDigest = prevMatch ? computeContentDigest(prevMatch) : '';
        const nextDigest = computeContentDigest(match);
        const key = `matchEvaluations:${match.matchId}`;
        if (!prevMatch || prevDigest !== nextDigest || !match.updatedAt) {
          match.updatedAt = new Date().toISOString();
        }
        if (!match.createdAt) match.createdAt = new Date().toISOString();

        serverCache.matchEvaluations[match.matchId] = match;
        persistServerCacheToDisk();
        if (!prevMatch || prevDigest !== nextDigest || serverCache.digests[key] !== nextDigest || serverCache.pendingFirestore[key]) {
          syncDocToFirestore('matchEvaluations', match.matchId, 'upsert');
        }
        return res.json({ ok: true, matchId: match.matchId, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
      }

      // 19. 경기 평가 삭제
      case 'deleteMatchEvaluation': {
        const { matchId } = payload;
        delete serverCache.matchEvaluations[matchId];
        persistServerCacheToDisk();
        syncDocToFirestore('matchEvaluations', matchId, 'delete');
        return res.json({ ok: true, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
      }

      // 20. 전체 대시보드 데이터 조회 (전용 서버 DB 즉시 응답; 강제 새로고침 시에만 재조회)
      case 'getAllData': {
        if (payload.forceRefresh || Object.keys(serverCache.users).length === 0 || Object.keys(serverCache.entries).length === 0) {
          await ensureServerCacheFromFirestore(Boolean(payload.forceRefresh));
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
        syncDocToFirestore('bugReports', reportId, 'upsert');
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
        syncDocToFirestore('bugReports', reportId, 'upsert', updates);
        return res.json({ ok: true, adminReply, adminReplyDate: dateStr, _engine: 'pdp-server-db' });
      }

      // 24. 오류 제보 삭제 (관리자 전용)
      case 'deleteBugReport': {
        const { reportId } = payload;
        if (!reportId) return res.json({ ok: false, error: '제보 ID가 필요합니다.' });
        delete serverCache.bugReports[reportId];
        persistServerCacheToDisk();
        syncDocToFirestore('bugReports', reportId, 'delete');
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
        serverCache.files[fileId] = fileRecord;
        syncDocToFirestore('files', fileId, 'upsert', fileRecord);

        const viewUrl = `/api/files/${fileId}`;
        return res.json({ ok: true, viewUrl, directUrl: viewUrl, fileUrl: viewUrl, _engine: 'pdp-server-db' });
      }

      case 'getSyncStatus': {
        return res.json(getServerSyncStatusSnapshot());
      }

      case 'flushPendingFirestore': {
        if (payload.force) {
          circuitBreaker.isOpen = false;
          circuitBreaker.reason = '';
        }
        const flushResult = await flushServerPendingFirestore();
        return res.json({
          ...getServerSyncStatusSnapshot(),
          ...flushResult
        });
      }

      case 'rehydrateServerFromClient': {
        let restoredCount = 0;
        const mergeNewest = (bucket, incomingMap, idKey) => {
          if (!incomingMap || typeof incomingMap !== 'object') return;
          Object.entries(incomingMap).forEach(([k, item]) => {
            if (!item || typeof item !== 'object') return;
            const docId = String(item[idKey] || k || '').trim();
            if (!docId) return;
            const existing = bucket[docId];
            if (!existing) {
              bucket[docId] = { ...item, [idKey]: docId };
              restoredCount++;
            } else {
              const exTs = existing.updatedAt ? new Date(existing.updatedAt).getTime() : 0;
              const inTs = item.updatedAt ? new Date(item.updatedAt).getTime() : 0;
              if (inTs > exTs) {
                bucket[docId] = { ...existing, ...item, [idKey]: docId };
                restoredCount++;
              }
            }
          });
        };

        mergeNewest(serverCache.users, payload.users, 'id');
        mergeNewest(serverCache.entries, payload.entries, 'entryId');
        mergeNewest(serverCache.diaries, payload.diaries, 'diaryId');
        mergeNewest(serverCache.matchEvaluations, payload.matches, 'matchId');
        mergeNewest(serverCache.bugReports, payload.bugReports, 'id');
        mergeNewest(serverCache.aiEvaluations, payload.aiEvaluations, 'evalId');

        if (payload.pendingFirestore && typeof payload.pendingFirestore === 'object') {
          Object.entries(payload.pendingFirestore).forEach(([k, item]) => {
            if (!item || typeof item !== 'object') return;
            const col = String(item.col || '').trim();
            const docId = String(item.docId || '').trim();
            if (!col || !docId) return;
            const key = `${col}:${docId}`;
            serverCache.pendingFirestore[key] = {
              key,
              col,
              docId,
              op: item.op === 'delete' ? 'delete' : 'upsert',
              partialData: item.partialData || null,
              updatedAt: item.updatedAt || new Date().toISOString(),
              reason: String(item.reason || 'CLIENT_REHYDRATE').slice(0, 180)
            };
          });
        }

        if (restoredCount > 0 || (payload.pendingFirestore && Object.keys(payload.pendingFirestore).length > 0)) {
          persistServerCacheToDisk();
        }
        const flushResult = (!circuitBreaker.check() && Object.keys(serverCache.pendingFirestore).length > 0)
          ? await flushServerPendingFirestore()
          : { flushed: 0, remaining: Object.keys(serverCache.pendingFirestore).length };

        return res.json({
          ...getServerSyncStatusSnapshot(),
          restoredCount,
          ...flushResult,
          _engine: 'pdp-server-db'
        });
      }

      case 'getUpdates': {
        const manifest = getServerUpdateManifest();
        return res.json({ ok: true, ...manifest });
      }

      // 26. AI 종합 평가 생성 helpers & async job handlers (지도자 전용 · 주기화 일지 + 경기 평가만 분석)
      case 'aiStartPlayerPlanJob': {
        const session = requireCoachSession(req, res);
        if (!session) return;
        await ensureServerCacheFromFirestore();
        cleanupAiGenerationJobs();

        const playerId = String(payload.playerId || '').trim();
        const periodKey = String(payload.periodKey || '4w').trim();
        const modelMode = String(payload.modelMode || 'fast').trim();
        await syncPlayerRecordsFromFirestore(playerId);

        if (!playerId || !serverCache.users[playerId]) {
          return res.json({ ok: false, code: 'PLAYER_NOT_FOUND', error: '분석할 선수를 선택해주세요.' });
        }

        const aggregated = aggregatePlayerTrainingAndMatchData(playerId, periodKey);
        if (aggregated.totalRecords === 0) {
          return res.json({
            ok: false,
            code: 'NO_DATA',
            error: `${aggregated.periodLabel} 구간에 분석할 주기화 일지나 경기 평가가 없습니다. 분석 기간을 "전체 기록"으로 변경하거나 기록 입력 후 다시 시도해주세요.`
          });
        }

        const ai = getGeminiClient();
        if (!ai) {
          return res.json({
            ok: false,
            code: 'AI_KEY_MISSING',
            error: '서버에 Gemini API 키(GEMINI_API_KEY)가 설정되지 않았습니다. 환경 변수 설정 후 다시 시도하거나 [직접 수동 작성]을 이용해주세요.'
          });
        }

        const jobId = `aijob_${sanitizeFileId(playerId)}_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
        const job = {
          jobId,
          playerId,
          requestedBy: session.user.id,
          periodKey: aggregated.periodKey,
          status: 'pending',
          stage: '주기화 일지·경기 평가 기록을 정리하고 있습니다...',
          createdAt: Date.now(),
          updatedAt: Date.now(),
          evaluation: null,
          error: '',
          errorCode: ''
        };
        aiGenerationJobs.set(jobId, job);

        setImmediate(async () => {
          job.status = 'running';
          job.stage = 'AI가 훈련·경기 수치와 작성 글을 종합 분석 중입니다...';
          job.updatedAt = Date.now();
          const result = await executePlayerAiPlanGeneration({
            ai,
            playerId,
            aggregated,
            requestedBy: session.user.id,
            modelMode
          });
          job.updatedAt = Date.now();
          if (result.ok && result.evaluation) {
            job.status = 'completed';
            job.stage = '분석 완료';
            job.evaluation = result.evaluation;
          } else {
            job.status = 'failed';
            job.stage = '분석 실패';
            job.error = result.error || 'AI 분석 생성에 실패했습니다.';
            job.errorCode = result.code || 'AI_GENERATION_FAILED';
          }
        });

        return res.json({
          ok: true,
          jobId,
          status: job.status,
          stage: job.stage,
          _engine: 'pdp-server-db'
        });
      }

      case 'aiGetPlayerPlanJobStatus': {
        const session = requireCoachSession(req, res);
        if (!session) return;
        cleanupAiGenerationJobs();

        const jobId = String(payload.jobId || '').trim();
        const job = aiGenerationJobs.get(jobId);
        if (!job) {
          return res.json({
            ok: false,
            code: 'JOB_NOT_FOUND',
            error: '진행 중인 분석 작업을 찾을 수 없거나 만료되었습니다. [다시 시도]를 눌러주세요.'
          });
        }
        if (job.requestedBy !== session.user.id && session.user.isAdmin !== true) {
          return res.json({
            ok: false,
            code: 'AUTH_REQUIRED',
            error: '해당 분석 작업에 접근할 권한이 없습니다.'
          });
        }

        return res.json({
          ok: true,
          jobId: job.jobId,
          status: job.status,
          stage: job.stage,
          evaluation: job.evaluation || null,
          error: job.error || '',
          errorCode: job.errorCode || '',
          elapsedMs: Date.now() - job.createdAt,
          _engine: 'pdp-server-db'
        });
      }

      case 'aiGeneratePlayerPlan': {
        const session = requireCoachSession(req, res);
        if (!session) return;
        await ensureServerCacheFromFirestore();

        const playerId = String(payload.playerId || '').trim();
        const periodKey = String(payload.periodKey || '4w').trim();
        const modelMode = String(payload.modelMode || 'fast').trim();
        await syncPlayerRecordsFromFirestore(playerId);

        if (!playerId || !serverCache.users[playerId]) {
          return res.json({ ok: false, code: 'PLAYER_NOT_FOUND', error: '분석할 선수를 선택해주세요.' });
        }

        const aggregated = aggregatePlayerTrainingAndMatchData(playerId, periodKey);
        if (aggregated.totalRecords === 0) {
          return res.json({
            ok: false,
            code: 'NO_DATA',
            error: `${aggregated.periodLabel} 구간에 분석할 주기화 일지나 경기 평가가 없습니다. 분석 기간을 "전체 기록"으로 변경하거나 기록 입력 후 다시 시도해주세요.`
          });
        }

        const ai = getGeminiClient();
        if (!ai) {
          return res.json({
            ok: false,
            code: 'AI_KEY_MISSING',
            error: '서버에 Gemini API 키(GEMINI_API_KEY)가 설정되지 않았습니다. 환경 변수 설정 후 다시 시도하거나 [직접 수동 작성]을 이용해주세요.'
          });
        }

        const result = await executePlayerAiPlanGeneration({
          ai,
          playerId,
          aggregated,
          requestedBy: session.user.id,
          modelMode
        });
        return res.json(result.ok ? { ...result, _engine: 'pdp-server-db' } : result);
      }

      // 28. AI 종합 평가 목록 조회 (지도자는 draft+published 전체, 선수는 본인 published만)
      case 'listAiEvaluations': {
        const session = getAuthenticatedSession(req);
        const reqUser = session?.user || (payload.requesterId ? serverCache.users[String(payload.requesterId)] : null);
        const hasCoachRole = session
          ? (session.user.role === 'coach' || session.user.isAdmin === true)
          : (payload.requesterRole === 'coach' && reqUser && (reqUser.role === 'coach' || reqUser.isAdmin === true));
        const isRequesterPlayer = !hasCoachRole;
        const requestedPlayerId = String(payload.playerId || '').trim();
        const effectivePlayerId = isRequesterPlayer
          ? String(session?.user?.role === 'player' ? session.user.id : (reqUser?.role === 'player' ? reqUser.id : requestedPlayerId)).trim()
          : requestedPlayerId;

        if (Object.keys(serverCache.aiEvaluations).length === 0 && !circuitBreaker.check()) {
          try {
            const snap = await fsOp(getDocs(collection(db, 'aiEvaluations')), 2500);
            snap.forEach(d => {
              const item = d.data();
              if (item && (item.evalId || d.id)) {
                const eid = item.evalId || d.id;
                serverCache.aiEvaluations[eid] = { ...item, evalId: eid };
              }
            });
            persistServerCacheToDisk();
          } catch (e) {}
        }

        const evaluations = (isRequesterPlayer && !effectivePlayerId)
          ? []
          : sortAiEvaluationsDesc(
              Object.values(serverCache.aiEvaluations).filter(ev => {
                if (!ev || !ev.evalId) return false;
                if (effectivePlayerId && ev.playerId !== effectivePlayerId) return false;
                if (isRequesterPlayer && ev.status !== 'published') return false;
                if (payload.status && ev.status !== payload.status) return false;
                return true;
              })
            );

        return res.json({ ok: true, evaluations, _engine: 'pdp-server-db' });
      }

      // 29. AI 종합 평가 초안 저장 및 선수 반영 (지도자 전용)
      case 'saveAiEvaluation': {
        const session = requireCoachSession(req, res);
        if (!session) return;

        const ev = payload.evaluation;
        if (!ev || !ev.playerId) {
          return res.json({ ok: false, error: '저장할 평가 대상 선수 정보가 없습니다.' });
        }
        const playerId = String(ev.playerId).trim();
        const playerUser = serverCache.users[playerId];
        const playerName = String(ev.playerName || playerUser?.name || playerId).trim();
        const nowIso = new Date().toISOString();
        const evalId = String(ev.evalId || '').trim() || `aieval_${sanitizeFileId(playerId)}_${Date.now()}`;
        const existing = serverCache.aiEvaluations[evalId] || {};
        const nextStatus = ev.status === 'published' ? 'published' : 'draft';
        const recommendedGoals = normalizeAiRecommendedGoals(ev?.recommendedGoals);

        const record = {
          evalId,
          playerId,
          playerName,
          periodKey: String(ev.periodKey || existing.periodKey || '4w'),
          periodLabel: String(ev.periodLabel || existing.periodLabel || '최근 4주'),
          status: nextStatus,
          summary: String(ev.summary || '').trim(),
          strengths: Array.isArray(ev.strengths) ? ev.strengths.map(s => String(s || '').trim()).filter(Boolean) : [],
          improvements: Array.isArray(ev.improvements) ? ev.improvements.map(s => String(s || '').trim()).filter(Boolean) : [],
          direction: String(ev.direction || '').trim(),
          recommendedGoals,
          coachNote: String(ev.coachNote || '').trim(),
          engine: String(ev.engine || existing.engine || 'manual').trim(),
          modelLabel: String(ev.modelLabel || existing.modelLabel || '').trim(),
          metricsSnapshot: ev.metricsSnapshot || existing.metricsSnapshot || aggregatePlayerTrainingAndMatchData(playerId, ev.periodKey || '4w').metricsSnapshot,
          generatedAt: existing.generatedAt || ev.generatedAt || nowIso,
          generatedBy: existing.generatedBy || ev.generatedBy || session.user.id,
          reviewedBy: session.user.id,
          reviewedByName: session.user.name || session.user.id,
          publishedAt: nextStatus === 'published' ? (existing.publishedAt || nowIso) : '',
          updatedAt: nowIso
        };

        if (!record.summary && !record.direction) {
          return res.json({ ok: false, error: '종합 진단 또는 방향성을 입력해주세요.' });
        }

        serverCache.aiEvaluations[evalId] = record;
        persistServerCacheToDisk();
        syncDocToFirestore('aiEvaluations', evalId, 'upsert');

        return res.json({ ok: true, evaluation: record, _engine: 'pdp-server-db' });
      }

      // 30. AI 종합 평가 삭제 (지도자 전용)
      case 'deleteAiEvaluation': {
        const session = requireCoachSession(req, res);
        if (!session) return;

        const evalId = String(payload.evalId || '').trim();
        if (!evalId) return res.json({ ok: false, error: '삭제할 평가 ID가 필요합니다.' });
        delete serverCache.aiEvaluations[evalId];
        persistServerCacheToDisk();
        syncDocToFirestore('aiEvaluations', evalId, 'delete');
        return res.json({ ok: true, syncStatus: getServerSyncStatusSnapshot(), _engine: 'pdp-server-db' });
      }

      default:
        return res.status(400).json({ ok: false, error: `알 수 없는 액션입니다: ${action}` });
    }
  } catch (err) {
    console.error(`API Error [${action}]:`, err);
    if (isQuotaOrTimeoutError(err)) {
      circuitBreaker.trip(err);
      if (action === 'getAllData') {
        await ensureServerCacheFromFirestore();
        return res.json(getAllDataFromServerCache());
      }
      if (action === 'listUsers') {
        await ensureServerCacheFromFirestore();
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
    startFirestoreAiJobBridge();
  });
}

export default app;
