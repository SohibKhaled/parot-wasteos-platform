'use strict';
/**
 * Off-site backups to Firebase Cloud Storage (a Google Cloud Storage bucket).
 *
 * A backup is one gzip file holding every file the platform keeps on disk (DATA_DIR, plus the
 * WhatsApp session folder when it lives elsewhere), so a restore brings back everything:
 * workspaces, bins, users, settings, sensor packets, audit log.
 *
 * Settings (environment variables):
 *   FIREBASE_SERVICE_ACCOUNT        the service account key JSON, raw or base64 (required)
 *   FIREBASE_STORAGE_BUCKET         e.g. my-project.firebasestorage.app (required)
 *   FIREBASE_BACKUP_PREFIX          folder in the bucket (default "parot-backups")
 *   FIREBASE_BACKUP_RETENTION_DAYS  older backups are deleted (default 30, 0 = keep all)
 *   BACKUP_ENCRYPTION_KEY           optional; when set, backups are AES-256-GCM encrypted
 *
 * Run as a script before the server starts:
 *   node firebase-backup.js restore-if-empty
 * restores the newest backup when the data folder is empty (a fresh deploy with no volume).
 */
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');

const FORMAT = 'PAROT-FULL-BACKUP-V1';
const ENC_MAGIC = Buffer.from('PRTENC1');
const MAX_FILE_BYTES = 25 * 1024 * 1024;
const API_BASE = (process.env.FIREBASE_STORAGE_API_BASE || 'https://storage.googleapis.com').replace(/\/$/, '');

function readServiceAccount() {
    const raw = String(process.env.FIREBASE_SERVICE_ACCOUNT || '').trim();
    if (!raw) return null;
    try {
        const text = raw.startsWith('{') ? raw : Buffer.from(raw, 'base64').toString('utf8');
        const sa = JSON.parse(text);
        if (!sa.client_email || !sa.private_key) return null;
        return sa;
    } catch {
        return null;
    }
}

function bucketName() {
    return String(process.env.FIREBASE_STORAGE_BUCKET || '').trim().replace(/^gs:\/\//, '').replace(/\/$/, '');
}

function prefix() {
    return String(process.env.FIREBASE_BACKUP_PREFIX || 'parot-backups').replace(/^\/+|\/+$/g, '');
}

function isConfigured() {
    return Boolean(readServiceAccount() && bucketName());
}

// ---------------------------------------------------------------- Google OAuth (service account JWT)
let cachedToken = null;

async function getAccessToken() {
    if (cachedToken && cachedToken.expiresAt > Date.now() + 60000) return cachedToken.token;
    const sa = readServiceAccount();
    if (!sa) throw new Error('FIREBASE_SERVICE_ACCOUNT is missing or not valid JSON');
    const tokenUri = sa.token_uri || 'https://oauth2.googleapis.com/token';
    const now = Math.floor(Date.now() / 1000);
    const b64u = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
    const unsigned = `${b64u({ alg: 'RS256', typ: 'JWT' })}.${b64u({
        iss: sa.client_email,
        scope: 'https://www.googleapis.com/auth/devstorage.read_write',
        aud: tokenUri,
        iat: now,
        exp: now + 3600
    })}`;
    const signature = crypto.sign('RSA-SHA256', Buffer.from(unsigned), sa.private_key).toString('base64url');
    const resp = await fetch(tokenUri, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: new URLSearchParams({ grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer', assertion: `${unsigned}.${signature}` }),
        signal: AbortSignal.timeout(15000)
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok || !data.access_token) throw new Error(`Google sign-in failed: ${data.error_description || data.error || resp.status}`);
    cachedToken = { token: data.access_token, expiresAt: Date.now() + (Number(data.expires_in) || 3600) * 1000 };
    return cachedToken.token;
}

async function gcs(method, url, { body, contentType, timeoutMs = 60000 } = {}) {
    const token = await getAccessToken();
    const headers = { Authorization: `Bearer ${token}` };
    if (contentType) headers['Content-Type'] = contentType;
    const resp = await fetch(url, { method, headers, body, signal: AbortSignal.timeout(timeoutMs) });
    if (!resp.ok) {
        const text = await resp.text().catch(() => '');
        let msg = text;
        try { msg = JSON.parse(text).error?.message || text; } catch {}
        throw new Error(`Firebase Storage ${method} ${resp.status}: ${String(msg).slice(0, 200)}`);
    }
    return resp;
}

const objectUrl = (name) => `${API_BASE}/storage/v1/b/${encodeURIComponent(bucketName())}/o/${encodeURIComponent(name)}`;

// ---------------------------------------------------------------- snapshot (collect / restore files)
function walk(root, rel, out, skip) {
    const dir = path.join(root, rel);
    let entries = [];
    try { entries = fs.readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const e of entries) {
        const r = rel ? path.posix.join(rel, e.name) : e.name;
        if (skip(r)) continue;
        if (e.isDirectory()) walk(root, r, out, skip);
        else if (e.isFile()) {
            const full = path.join(root, r);
            const size = fs.statSync(full).size;
            if (size <= MAX_FILE_BYTES) out[r] = fs.readFileSync(full).toString('base64');
        }
    }
}

/** roots: { name: { dir, skip: [relative paths to leave out] } } */
function buildSnapshot(roots) {
    const payload = { format: FORMAT, createdAt: new Date().toISOString(), roots: {} };
    let files = 0;
    for (const [name, cfg] of Object.entries(roots)) {
        if (!cfg?.dir || !fs.existsSync(cfg.dir)) continue;
        const skipList = (cfg.skip || []).map(s => s.replace(/\/+$/, ''));
        const out = {};
        walk(cfg.dir, '', out, (r) => skipList.some(s => r === s || r.startsWith(`${s}/`)));
        payload.roots[name] = out;
        files += Object.keys(out).length;
    }
    let buf = zlib.gzipSync(Buffer.from(JSON.stringify(payload)), { level: 9 });
    const key = encryptionKey();
    if (key) {
        const iv = crypto.randomBytes(12);
        const cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
        const enc = Buffer.concat([cipher.update(buf), cipher.final()]);
        buf = Buffer.concat([ENC_MAGIC, iv, cipher.getAuthTag(), enc]);
    }
    return { buffer: buf, files, encrypted: Boolean(key), createdAt: payload.createdAt };
}

function encryptionKey() {
    const k = String(process.env.BACKUP_ENCRYPTION_KEY || '');
    return k ? crypto.createHash('sha256').update(k).digest() : null;
}

function parseSnapshot(buf) {
    let data = buf;
    if (data.subarray(0, ENC_MAGIC.length).equals(ENC_MAGIC)) {
        const key = encryptionKey();
        if (!key) throw new Error('This backup is encrypted: set BACKUP_ENCRYPTION_KEY to the key used when it was made');
        const iv = data.subarray(7, 19);
        const tag = data.subarray(19, 35);
        const decipher = crypto.createDecipheriv('aes-256-gcm', key, iv);
        decipher.setAuthTag(tag);
        data = Buffer.concat([decipher.update(data.subarray(35)), decipher.final()]);
    }
    const payload = JSON.parse(zlib.gunzipSync(data).toString('utf8'));
    if (payload.format !== FORMAT || !payload.roots) throw new Error('Not a PAROT full backup');
    return payload;
}

/** Writes the snapshot's files back. roots: { name: { dir } }. Returns the number of files written. */
function restoreSnapshot(buf, roots) {
    const payload = parseSnapshot(buf);
    let written = 0;
    for (const [name, files] of Object.entries(payload.roots)) {
        const dir = roots[name]?.dir;
        if (!dir) continue;
        const base = path.resolve(dir);
        for (const [rel, b64] of Object.entries(files)) {
            const target = path.resolve(base, rel);
            if (!target.startsWith(base + path.sep)) continue; // never write outside the folder
            fs.mkdirSync(path.dirname(target), { recursive: true });
            fs.writeFileSync(target, Buffer.from(b64, 'base64'));
            written++;
        }
    }
    return { written, createdAt: payload.createdAt };
}

// ---------------------------------------------------------------- bucket operations
async function listBackups() {
    const items = [];
    let pageToken = '';
    do {
        const q = new URLSearchParams({ prefix: `${prefix()}/`, maxResults: '1000' });
        if (pageToken) q.set('pageToken', pageToken);
        const resp = await gcs('GET', `${API_BASE}/storage/v1/b/${encodeURIComponent(bucketName())}/o?${q}`, { timeoutMs: 20000 });
        const data = await resp.json();
        for (const o of data.items || []) items.push({ name: o.name, sizeBytes: Number(o.size) || 0, createdAt: o.timeCreated });
        pageToken = data.nextPageToken || '';
    } while (pageToken);
    return items.sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt)));
}

async function uploadBackup(roots, label = 'daily') {
    const snap = buildSnapshot(roots);
    const stamp = snap.createdAt.replace(/[:.]/g, '-');
    const safeLabel = String(label).replace(/[^a-z0-9-]/gi, '').slice(0, 20) || 'backup';
    const name = `${prefix()}/${stamp.slice(0, 10)}/parot-${stamp}-${safeLabel}.json.gz${snap.encrypted ? '.enc' : ''}`;
    const url = `${API_BASE}/upload/storage/v1/b/${encodeURIComponent(bucketName())}/o?uploadType=media&name=${encodeURIComponent(name)}`;
    await gcs('POST', url, { body: snap.buffer, contentType: 'application/octet-stream', timeoutMs: 120000 });
    const deleted = await pruneOld().catch(() => 0);
    return { name, sizeBytes: snap.buffer.length, files: snap.files, encrypted: snap.encrypted, createdAt: snap.createdAt, deleted };
}

async function pruneOld() {
    const days = Number(process.env.FIREBASE_BACKUP_RETENTION_DAYS ?? 30);
    if (!(days > 0)) return 0;
    const cutoff = Date.now() - days * 86400000;
    const all = await listBackups();
    let deleted = 0;
    // Always keep the 3 newest, whatever their age.
    for (const o of all.slice(3)) {
        if (Date.parse(o.createdAt) < cutoff) {
            await gcs('DELETE', objectUrl(o.name), { timeoutMs: 20000 });
            deleted++;
        }
    }
    return deleted;
}

async function downloadBackup(name) {
    if (!String(name).startsWith(`${prefix()}/`)) throw new Error('Not a backup of this platform');
    const resp = await gcs('GET', `${objectUrl(name)}?alt=media`, { timeoutMs: 120000 });
    return Buffer.from(await resp.arrayBuffer());
}

module.exports = { isConfigured, bucketName, prefix, buildSnapshot, parseSnapshot, restoreSnapshot, listBackups, uploadBackup, downloadBackup };

// ---------------------------------------------------------------- CLI: restore-if-empty (runs before server.js)
if (require.main === module && process.argv[2] === 'restore-if-empty') {
    (async () => {
        const dataDir = process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
        const waDir = path.join(__dirname, 'data', 'wa_sessions');
        if (!isConfigured()) return;
        if (fs.existsSync(path.join(dataDir, 'tenants.json')) || fs.existsSync(path.join(dataDir, 'tenant_states.json'))) {
            console.log('[BACKUP] Data folder has data: no restore needed.');
            return;
        }
        try {
            // A "pre-restore" copy is the state just before an admin restored an older backup: skip it,
            // so a redeploy right after a restore keeps the restored data.
            const all = await listBackups();
            const latest = all.find(o => !o.name.includes('-pre-restore.')) || all[0];
            if (!latest) return console.log('[BACKUP] Data folder is empty and Firebase has no backup yet: starting fresh.');
            const { written, createdAt } = restoreSnapshot(await downloadBackup(latest.name), { data: { dir: dataDir }, wa: { dir: waDir } });
            console.log(`[BACKUP] Data folder was empty: restored ${written} files from ${latest.name} (made ${createdAt}).`);
        } catch (err) {
            console.error(`[BACKUP] Could not restore from Firebase: ${err.message}. Starting with an empty data folder.`);
        }
    })();
}
