# PAROT WasteOS™ — Smart Waste & IoT Fleet Management Platform

Enterprise IoT platform built with **Node.js backend** and **zero-pixelation Vector GL GIS maps** for smart municipal waste management, Dingtek DF703 4G telemetry ingestion, AI route optimization, driver GPS compliance monitoring, and enterprise cloud/security governance.

---

## Key Capabilities

- **Dingtek DF703 4G Protocol V2.8 Ready:** Bit-accurate ASCII uplink decoder (`0x01` Abnormal Alert, `0x02` Heartbeat with/without IEEE-754 GPS, `0x03` Config Confirmation) + Downlink Command Builder (`80029999` + `01..0D` + `81`) + Domain & API Gateway ingestion (`ingest.parotcorp.com;5000;` -> `POST /api/df703/ingest`) with zero single-IP lock-in.
- **Wheeled Container Markers & Clean Geospatial Spacing:** Interactive MapLibre GL Vector Maps (up to Z20+ zoom clarity) displaying well-spaced wheeled municipal bin pins with real-time fill %, fire heat, fall/tilt angle, and battery status.
- **Driver Mobile GPS & Route Compliance Monitor:** Compares Planned AI Route vs Actual Driver track (`GET/POST /api/driver/gps`), flags off-route detours with wasted fuel calculation, and streams live trip narration.
- **3-Month Operating Cost ROI & Excel CSV Export:** One-click 90-day CSV export (`GET /api/export/history.csv`) with UTF-8 BOM for Arabic/English Excel compatibility plus Labor, Fuel, and Fleet Maintenance ROI proof.
- **Enterprise Cloud Costing, Cybersecurity, <1-Hour DR & SLA:** Interactive `Pay-As-You-Go` vs `Dedicated VM` estimator, dual-layer security model, `SHA-256` Disaster Recovery Snapshot/Restore (`GET /api/backup/snapshot`, `POST /api/backup/restore`), and formal P1–P4 SLA matrix.
- **Bilingual UI (English / Arabic RTL) & Light/Dark Themes.**

---

## Backend API Endpoints (`server.js`)

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | Render health & TCP bridge status |
| `GET` | `/api/status` | Platform telemetry counter & recent records |
| `POST` | `/api/df703/ingest` | Parse & ingest DF703 V2.8 ASCII frames (`01`, `02`, `03`) |
| `GET` | `/api/df703/packets` | List decoded DF703 frames & pending downlinks |
| `POST` | `/api/df703/downlink` | Queue ASCII downlink command (`80029999...81`) |
| `GET/POST` | `/api/driver/gps` | Track driver GPS compliance & route deviations |
| `GET` | `/api/export/history.csv` | Download 90-day Excel-ready history CSV |
| `GET/POST` | `/api/backup/snapshot`, `/restore` | Export or verify <1-hour Disaster Recovery snapshots |
| `GET` | `/api/df703/devices` | Latest state of every DF703 that reported |
| `POST` | `/api/df703/devices/:imei/settings` | Set a sensor's bin depth, e.g. `{"binDepthMm": 1100}` (used for fill %) |

### How DF703 readings are interpreted

- **Fill %** = `(binDepthMm - distance) / binDepthMm`. Default depth `BIN_DEPTH_MM` (1000 mm); set the real depth per sensor with the settings endpoint above.
- **No echo:** a distance of `9999 mm` (`0x270F`) means the ultrasonic pulse got no echo (sensor tilted, lid open, nothing in range). It is shown as "No echo", not 0%, and the bin keeps its last valid fill.
- **Battery:** the sensor reports voltage only. The platform shows the median of the last 5 readings plus a state: `good`, `low` (< `BATT_LOW_V`, default 3.3 V, or the sensor's own low-battery bit) or `critical` (< `BATT_CRITICAL_V`, default 3.1 V).
- **Signal:** RSRP arrives as dBm x 10 (`-650` = -65.0 dBm) and is exposed as `rsrpDbm`.
- **Alarms:** the sensor's own fire / fall bits also raise the dashboard alerts.

---

## Security settings (set these in production)

| Variable | Purpose |
|---|---|
| `SESSION_SECRET` | Random string, at least 32 characters. Signs login sessions and encrypts stored integration secrets. Without it a random secret is kept in `data/`, and sessions reset if that folder is lost. |
| `BOOTSTRAP_ADMIN_PASSWORD` | Password (12+ characters) for `admin@tmg-madinaty.com` when the account is created or reset. |
| `DEMO_SEED_PASSWORD` | Password (12+ characters) for the other seed accounts. |
| `INGEST_TOKEN` | Bearer token for external gateways posting to `/api/df703/ingest` and `/api/telemetry`. Signed-in admins can always use them from the dashboard. |
| `ALLOW_DEMO_LOGIN` | `true` enables the password-less demo profiles on the login screen. Keep it unset in production. |

The seed accounts' old passwords were published in this repository and are revoked: any account still using one is reset at startup. If `BOOTSTRAP_ADMIN_PASSWORD` / `DEMO_SEED_PASSWORD` are not set, the new one-time passwords are printed once in the server log (lines starting with `[SECURITY]`).

Without a session, the API only answers `/api/auth/*`, `/api/tenants`, `/api/devices/categories`, `/api/status` and a minimal `/api/health`. Only the app's own files are served: `README`, `package-lock.json`, `data/` and source are not. Internal PDFs need a signed-in user, and commercial proposals need a PAROT super admin.

---

## Quick Start

```bash
git clone https://github.com/SohibKhaled/parot-wasteos-platform.git
cd parot-wasteos-platform

node server.js
# Open http://127.0.0.1:3005/
```

---

**PAROT Corp** — *Smart City & Fleet Operations*
Website: https://parotcorp.com

---

## Persistent storage (IMPORTANT on Railway / Render)

Bins, users, tenants and sensor history are stored as files in `DATA_DIR`. Container filesystems on Railway are
**ephemeral** — without a volume everything is wiped on every redeploy (bins "disappear").

1. In Railway: **Service → Settings → Volumes → New Volume**, mount path `/data`.
2. Add the variable `DATA_DIR=/data` (a Railway Volume is also auto-detected via `RAILWAY_VOLUME_MOUNT_PATH`).
3. Redeploy once. From then on bins, users and settings survive updates. `GET /health` (signed-in admin) reports `persistentStorage.ok`.

Recovery: a live sensor that reconnects with an unknown IMEI now appears under **Pending Devices** (including on the TMG
tenant), so it can be re-approved in one click.

## Daily off-site backup to Firebase

Once a day the server uploads a full copy of the data folder (workspaces, bins, users, settings, sensor packets,
audit log, WhatsApp session) to Firebase, and deletes copies older than 30 days (the 3 newest are always kept).
Super Admins see the list under **OWASP, Users & Backups → Firebase Cloud Backup**, can back up now, and can restore
any copy (the current data is backed up first, then the server restarts to load the restored files). If the server
starts with an empty data folder (a fresh deploy with no volume), `npm start` restores the newest backup first.

By default backups go to **Cloud Firestore**, which works on the free Spark plan: each backup is split into 900 KB
pieces in the collection `parot-backups` and checked with SHA-256 when it is read back. Set
`FIREBASE_BACKUP_TARGET=storage` to use a Cloud Storage bucket instead (needs the Blaze plan).

| Variable | Value |
|---|---|
| `FIREBASE_SERVICE_ACCOUNT` | The service account key JSON (Firebase console → Project settings → Service accounts → Generate new private key), pasted as is or base64 |
| `FIREBASE_BACKUP_TARGET` | Optional: `firestore` (default) or `storage` |
| `FIREBASE_STORAGE_BUCKET` | Storage only: the bucket name, e.g. `my-project.firebasestorage.app` (without `gs://`) |
| `FIREBASE_FIRESTORE_DATABASE` | Firestore only, optional: database id, default `(default)` |
| `BACKUP_ENCRYPTION_KEY` | Optional. Encrypts backups (AES-256-GCM). Keep it safe: without it a backup cannot be restored |
| `FIREBASE_BACKUP_RETENTION_DAYS` | Optional, default 30 (`0` keeps everything) |
| `FIREBASE_BACKUP_PREFIX` | Optional collection / folder name, default `parot-backups` |

The code is in `firebase-backup.js` (no extra packages). Keep the service account key out of Git. To move the backups
to the client's own Firebase project later, replace `FIREBASE_SERVICE_ACCOUNT` with a key from their project.
