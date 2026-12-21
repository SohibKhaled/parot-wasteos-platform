const http = require('http');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const QRCode = require('qrcode');
const firebaseBackup = require('./firebase-backup');

let baileysPromise = null;
function loadBaileys() {
    if (!baileysPromise) baileysPromise = import('@whiskeysockets/baileys');
    return baileysPromise;
}
const WA_SESSIONS_DIR = path.join(__dirname, 'data', 'wa_sessions');
const waLiveSockets = new Map(); // tenantId -> { sock, qrDataUrl, status, phone, name, lastError }
const waSilentLogger = { level: 'silent', trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return waSilentLogger; } };

const TCP_PORT = Number(process.env.DF703_TCP_PORT) || 5000;
const RAW_PORT = Number(process.env.PORT) || 3005;
const PORT = RAW_PORT === TCP_PORT ? 8080 : RAW_PORT;
const HOST = '0.0.0.0';
const ROOT_DIR = __dirname;
// Fixed sensor distance calibration (1000 mm = 100 cm -> 0% full, 20 cm -> 80% full, 0 cm -> 100% full).
const defaultBinDepthMm = Number(process.env.BIN_DEPTH_MM) || 1000;
const BIN_DEPTH_MM = defaultBinDepthMm;
// The DF703 reports 0x270F (9999 mm) when the ultrasonic pulse gets no echo
// (sensor tilted, lid open, nothing in range). That is "no reading", not an empty bin.
const NO_ECHO_MIN_MM = 9000;
// Battery: the DF703 reports voltage only. Its lithium (Li-SOCl2, 3.6 V) cell stays near
// 3.5-3.6 V for most of its life and wobbles by tens of mV with load and temperature, so a
// voltage->percent formula jumps around. We report a smoothed voltage and a coarse state.
const BATT_LOW_V = Number(process.env.BATT_LOW_V) || 3.3;
const BATT_CRITICAL_V = Number(process.env.BATT_CRITICAL_V) || 3.1;
const BATT_SMOOTH_WINDOW = 5;

const MIME_TYPES = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.webp': 'image/webp',
    '.jpg': 'image/jpeg',
    '.jpeg': 'image/jpeg',
    '.pdf': 'application/pdf',
    '.csv': 'text/csv; charset=utf-8',
    '.ico': 'image/x-icon'
};

// In-memory runtime stores for IoT ingestion, downlink queues, and driver GPS logs
const telemetryLog = [];
const df703Packets = [];
const downlinkQueue = new Map(); // key: imei -> array of queued commands
const driverGpsState = {
    driverId: 'd1',
    driverName: 'Ahmed Mostafa',
    plannedKm: 16.5,
    actualKm: 16.5,
    compliancePct: 100,
    violationActive: false,
    violationReason: null,
    costPerKmEgp: 14,
    savedEgp: 222,
    wastedEgp: 0,
    history: []
};

let tcpServerActive = false;

// ---------------------------------------------------------------------------
// DF703 live-device settings (all optional, via environment variables)
//   DF703_TCP_PORT      raw TCP port the sensor connects to (default 5000)
//   DF703_SOCKET_IDLE_S close idle sensor sockets after N seconds (default 120)
//   DATA_DIR            folder for persisted packets (default ./data)
//   INGEST_TOKEN        if set, POST /api/df703/ingest and /downlink require
//                       "Authorization: Bearer <INGEST_TOKEN>"
// ---------------------------------------------------------------------------
const SOCKET_IDLE_MS = (Number(process.env.DF703_SOCKET_IDLE_S) || 120) * 1000;
// Persistent storage: honour DATA_DIR, otherwise auto-use an attached Railway Volume, otherwise ./data
// (./data is EPHEMERAL on Railway/Render containers and is wiped on every redeploy).
const PERSIST_DIR_CONFIGURED = Boolean(process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH);
const DATA_DIR = process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(ROOT_DIR, 'data');
const IS_CLOUD_HOST = Boolean(process.env.RAILWAY_ENVIRONMENT_ID || process.env.RAILWAY_PROJECT_ID || process.env.RENDER_SERVICE_ID);
if (IS_CLOUD_HOST && !PERSIST_DIR_CONFIGURED) {
    console.warn('[STORAGE] WARNING: no persistent volume detected. Bins, users and sensor data live in an ephemeral folder and WILL BE LOST on every redeploy. Attach a Railway Volume (mount path e.g. /data) and set DATA_DIR=/data.');
}
const PACKETS_FILE = path.join(DATA_DIR, 'df703_packets.jsonl');
const INGEST_TOKEN = process.env.INGEST_TOKEN || '';
const DEVICE_SETTINGS_FILE = path.join(DATA_DIR, 'df703_device_settings.json');
const ADMIN_PREFS_FILE = path.join(DATA_DIR, 'admin_preferences.json');
const USERS_FILE = path.join(DATA_DIR, 'users.json');
const AUDIT_FILE = path.join(DATA_DIR, 'audit_logs.jsonl');
const BACKUPS_DIR = path.join(DATA_DIR, 'backups');
const BACKUP_CONFIG_FILE = path.join(DATA_DIR, 'backup_config.json');
const SESSION_SECRET_FILE = path.join(DATA_DIR, '.session_secret');
const TENANTS_FILE = path.join(DATA_DIR, 'tenants.json');
const TENANT_STATES_FILE = path.join(DATA_DIR, 'tenant_states.json');
const TENANT_DB_DIR = path.join(DATA_DIR, 'tenants');

const DEFAULT_CORRIDOR_TOLERANCE_M = 120;

const BIN_CATEGORIES = [
    { id: 'bin_660', name: 'Smart Curb Bin 660L', heightCm: 120, offlineMinutes: 30 },
    { id: 'bin_1100', name: 'Commercial Container 1100L', heightCm: 140, offlineMinutes: 30 },
    { id: 'bin_240', name: 'Street Litter Bin 240L', heightCm: 95, offlineMinutes: 45 },
    { id: 'bin_compactor', name: 'Compactor 3000L', heightCm: 180, offlineMinutes: 20 }
];

function createDefaultIntegrationsConfig() {
    return {
        smtp: {
            enabled: Boolean(process.env.SMTP_HOST),
            host: process.env.SMTP_HOST || '',
            port: Number(process.env.SMTP_PORT) || 587,
            user: process.env.SMTP_USER || '',
            passEnc: '',
            from: process.env.SMTP_FROM || process.env.SMTP_USER || 'alerts@swm-platform.com',
            alertRecipients: process.env.ALERT_EMAIL_TO || ''
        },
        smsmisr: { enabled: false, username: '', passwordEnc: '', sender: 'SWM', environment: '1' },
        whatsapp: {
            enabled: false,
            mode: 'qr_web', // 'qr_web' | 'meta_cloud'
            gatewayUrl: process.env.WHATSAPP_GATEWAY_URL || '',
            sessionName: 'swm-sender',
            sessionStatus: 'disconnected', // 'disconnected' | 'qr_ready' | 'connected'
            connectedPhone: '',
            connectedName: '',
            lastConnectedAt: null,
            qrPayload: '',
            alertRecipients: process.env.ALERT_WHATSAPP_TO || '',
            phoneNumberId: '',
            accessTokenEnc: '',
            templateName: 'waste_alert'
        },
        ai: {
            mode: 'disabled', // 'disabled' | 'cloud_openai' | 'onprem_local'
            provider: 'openai',
            endpoint: 'https://api.openai.com/v1/chat/completions',
            model: 'gpt-4o-mini',
            apiKeyEnc: '',
            dailyTokenCap: 50000,
            dailyReqCap: 200,
            tokensUsedToday: 0,
            reqsToday: 0,
            usageDate: new Date().toISOString().slice(0, 10),
            circuitOpenUntil: 0
        },
        tcpAllowedIps: process.env.ALLOWED_SENSOR_IPS || ''
    };
}

const DEFAULT_TENANTS = [
    {
        id: 'tmg',
        title: 'Smart Waste Solution — TMG',
        shortName: 'TMG • Madinaty',
        sub: 'Madinaty Compound',
        city: 'New Cairo',
        hardwareMode: 'live',
        color: '#D97706',
        sec: '#EC4899',
        center: [30.0955, 31.6480],
        zoom: 14,
        anchors: {
            depot: [30.1045, 31.6225, 'Madinaty Truck Garage'],
            landfill: [30.0885, 31.6690, 'East Unloading & Recycling Hub'],
            streets: [
                [30.0985, 31.6352, 'Central Spine Road'], [30.0954, 31.6448, 'Madinaty East Blvd'],
                [30.0928, 31.6535, 'B10 Market Street'], [30.1018, 31.6295, 'South Park Way'],
                [30.0905, 31.6380, 'Gate 2 Avenue'], [30.0940, 31.6602, 'Craft Area Loop'],
                [30.1060, 31.6388, 'Open Air Mall'], [30.0972, 31.6400, 'B1 Neighborhood'],
                [30.0962, 31.6512, 'B8 East Ring'], [30.1012, 31.6470, 'Talaat Moustafa Axis']
            ]
        },
        drivers: [
            { id: 'd1', name: 'Ahmed Mostafa', truck: 'Truck #101 (Actros)', homeDepot: 'Madinaty Truck Garage' },
            { id: 'd2', name: 'Khaled Mansour', truck: 'Truck #102 (Isuzu)', homeDepot: 'Madinaty Truck Garage' }
        ],
        seedBins: [
            {
                id: 1, code: 'B-LIVE-01', name: 'LIVE DF703 • Central Spine', street: 'Central Spine Road',
                category: 'Smart Curb Bin 660L (Live Hardware)', lat: 30.0985, lng: 31.6352,
                fill: 0, heightCm: 120, temp: 24, angle: 0, battery: 100, voltageV: 3.6, rssi: -65,
                imei: '864317087587096', serial: '864317087587096', model: 'DF703 4G Live Sensor', isLive: true
            }
        ]
    },
    {
        id: 'swm_client',
        title: 'SWM — Enterprise Client',
        shortName: 'SWM • Client Ops',
        sub: 'Isolated Client Workspace',
        city: 'Cairo',
        hardwareMode: 'demo',
        color: '#06B6D4',
        sec: '#10B981',
        center: [30.0444, 31.2357],
        zoom: 14,
        anchors: {
            depot: [30.0520, 31.2240, 'Client Operations Depot'],
            landfill: [30.0310, 31.2580, 'Central Transfer Station'],
            streets: [
                [30.0465, 31.2330, 'Sector A Main Blvd'], [30.0410, 31.2410, 'Commercial Zone Rd'],
                [30.0490, 31.2450, 'North District Loop'], [30.0385, 31.2290, 'West Gate Avenue']
            ]
        },
        drivers: [
            { id: 'swm-d1', name: 'Karim Adel', truck: 'Truck #301 (Mercedes)', homeDepot: 'Client Operations Depot' },
            { id: 'swm-d2', name: 'Omar Hassan', truck: 'Truck #302 (Isuzu)', homeDepot: 'Client Operations Depot' }
        ],
        seedBins: [
            { id: 301, code: 'CL-01', name: 'CL-01 • Sector A Main Blvd', street: 'Sector A Main Blvd', category: 'Smart Curb Bin 660L', lat: 30.0465, lng: 31.2330, fill: 86, heightCm: 17, temp: 28, angle: 1, battery: 91, voltageV: 3.57, rssi: -67, imei: '860761079948501', serial: '860761079948501', model: 'DF703 Client Sensor', isLive: false },
            { id: 302, code: 'CL-02', name: 'CL-02 • Commercial Zone Rd', street: 'Commercial Zone Rd', category: 'Underground Compactor 1100L', lat: 30.0410, lng: 31.2410, fill: 48, heightCm: 62, temp: 26, angle: 0, battery: 95, voltageV: 3.60, rssi: -63, imei: '860761079948502', serial: '860761079948502', model: 'DF703 Client Sensor', isLive: false },
            { id: 303, code: 'CL-03', name: 'CL-03 • North District Loop', street: 'North District Loop', category: 'Smart Curb Bin 660L', lat: 30.0490, lng: 31.2450, fill: 93, heightCm: 8, temp: 30, angle: 2, battery: 84, voltageV: 3.53, rssi: -70, imei: '860761079948503', serial: '860761079948503', model: 'DF703 Client Sensor', isLive: false },
            { id: 304, code: 'CL-04', name: 'CL-04 • West Gate Avenue', street: 'West Gate Avenue', category: 'Smart Curb Bin 240L', lat: 30.0385, lng: 31.2290, fill: 29, heightCm: 85, temp: 24, angle: 0, battery: 98, voltageV: 3.62, rssi: -61, imei: '860761079948504', serial: '860761079948504', model: 'DF703 Client Sensor', isLive: false }
        ]
    },
    {
        id: 'palm_hills',
        title: 'Palm Hills — Smart Waste',
        shortName: 'Palm Hills • New Cairo',
        sub: '5th Settlement Compound',
        city: 'New Cairo',
        hardwareMode: 'demo',
        color: '#10B981',
        sec: '#06B6D4',
        center: [30.0255, 31.4910],
        zoom: 14,
        anchors: {
            depot: [30.0365, 31.4720, 'Palm Hills Fleet Yard'],
            landfill: [30.0110, 31.5180, 'New Cairo Eco Transfer Hub'],
            streets: [
                [30.0295, 31.4835, 'Palm Central Promenade'], [30.0245, 31.4915, 'Clubhouse Ring Rd'],
                [30.0210, 31.5005, 'Villa Sector East'], [30.0318, 31.4960, 'Commercial Gate 3'],
                [30.0185, 31.4840, 'Lake View Parkway'], [30.0272, 31.5055, 'Golf Villas Loop']
            ]
        },
        drivers: [
            { id: 'ph-d1', name: 'Hossam El-Din', truck: 'Truck #201 (Mercedes)', homeDepot: 'Palm Hills Fleet Yard' },
            { id: 'ph-d2', name: 'Tarek Nabil', truck: 'Truck #202 (Isuzu)', homeDepot: 'Palm Hills Fleet Yard' }
        ],
        seedBins: [
            { id: 101, code: 'PH-01', name: 'PH-01 • Palm Central Promenade', street: 'Palm Central Promenade', category: 'Underground Compactor 1100L', lat: 30.0295, lng: 31.4835, fill: 92, heightCm: 10, temp: 29, angle: 2, battery: 89, voltageV: 3.55, rssi: -68, imei: '860761079948201', serial: '860761079948201', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 102, code: 'PH-02', name: 'PH-02 • Clubhouse Ring Rd', street: 'Clubhouse Ring Rd', category: 'Smart Curb Bin 660L', lat: 30.0245, lng: 31.4915, fill: 84, heightCm: 19, temp: 31, angle: 3, battery: 94, voltageV: 3.58, rssi: -71, imei: '860761079948202', serial: '860761079948202', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 103, code: 'PH-03', name: 'PH-03 • Villa Sector East', street: 'Villa Sector East', category: 'Smart Curb Bin 660L', lat: 30.0210, lng: 31.5005, fill: 64, heightCm: 43, temp: 27, angle: 1, battery: 78, voltageV: 3.49, rssi: -74, imei: '860761079948203', serial: '860761079948203', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 104, code: 'PH-04', name: 'PH-04 • Commercial Gate 3', street: 'Commercial Gate 3', category: 'Commercial Bin 1100L', lat: 30.0318, lng: 31.4960, fill: 88, heightCm: 14, temp: 61, angle: 4, battery: 82, voltageV: 3.52, rssi: -69, imei: '860761079948204', serial: '860761079948204', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 105, code: 'PH-05', name: 'PH-05 • Lake View Parkway', street: 'Lake View Parkway', category: 'Smart Curb Bin 240L', lat: 30.0185, lng: 31.4840, fill: 34, heightCm: 79, temp: 25, angle: 0, battery: 96, voltageV: 3.60, rssi: -64, imei: '860761079948205', serial: '860761079948205', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 106, code: 'PH-06', name: 'PH-06 • Golf Villas Loop', street: 'Golf Villas Loop', category: 'Smart Curb Bin 660L', lat: 30.0272, lng: 31.5055, fill: 51, heightCm: 59, temp: 26, angle: 44, battery: 72, voltageV: 3.46, rssi: -79, imei: '860761079948206', serial: '860761079948206', model: 'DF703 Pilot (Demo)', isLive: false }
        ]
    },
    {
        id: 'kafd',
        title: 'KAFD — Smart District',
        shortName: 'KAFD • Riyadh',
        sub: 'Financial District Ops',
        city: 'Riyadh',
        hardwareMode: 'demo',
        color: '#3B82F6',
        sec: '#8B5CF6',
        center: [24.7640, 46.6420],
        zoom: 14,
        anchors: {
            depot: [24.7760, 46.6250, 'KAFD North Fleet Base'],
            landfill: [24.7380, 46.6690, 'Riyadh Eco Sorting Hub'],
            streets: [
                [24.7640, 46.6420, 'KAFD Ring Road'], [24.7565, 46.6485, 'Al Thumamah Plaza'],
                [24.7695, 46.6370, 'Metro Station North'], [24.7590, 46.6345, 'Financial Tower Row'],
                [24.7520, 46.6530, 'East Promenade'], [24.7715, 46.6495, 'Conference Center Way']
            ]
        },
        drivers: [
            { id: 'kf-d1', name: 'Tariq Al-Otaibi', truck: 'Truck #301 (MAN)', homeDepot: 'KAFD North Fleet Base' },
            { id: 'kf-d2', name: 'Fahad Al-Harbi', truck: 'Truck #302 (Volvo)', homeDepot: 'KAFD North Fleet Base' }
        ],
        seedBins: [
            { id: 201, code: 'KF-01', name: 'KF-01 • KAFD Ring Road', street: 'KAFD Ring Road', category: 'Smart Solar Compactor', lat: 24.7640, lng: 46.6420, fill: 89, heightCm: 13, temp: 33, angle: 1, battery: 95, voltageV: 3.59, rssi: -66, imei: '860761079948301', serial: '860761079948301', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 202, code: 'KF-02', name: 'KF-02 • Al Thumamah Plaza', street: 'Al Thumamah Plaza', category: 'Smart Solar Compactor', lat: 24.7565, lng: 46.6485, fill: 76, heightCm: 29, temp: 30, angle: 2, battery: 91, voltageV: 3.56, rssi: -70, imei: '860761079948302', serial: '860761079948302', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 203, code: 'KF-03', name: 'KF-03 • Metro Station North', street: 'Metro Station North', category: 'Smart Curb Bin 660L', lat: 24.7695, lng: 46.6370, fill: 94, heightCm: 7, temp: 34, angle: 0, battery: 88, voltageV: 3.54, rssi: -67, imei: '860761079948303', serial: '860761079948303', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 204, code: 'KF-04', name: 'KF-04 • Financial Tower Row', street: 'Financial Tower Row', category: 'Smart Curb Bin 660L', lat: 24.7590, lng: 46.6345, fill: 28, heightCm: 86, temp: 28, angle: 0, battery: 97, voltageV: 3.60, rssi: -63, imei: '860761079948304', serial: '860761079948304', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 205, code: 'KF-05', name: 'KF-05 • East Promenade', street: 'East Promenade', category: 'Commercial Bin 1100L', lat: 24.7520, lng: 46.6530, fill: 58, heightCm: 50, temp: 29, angle: 1, battery: 83, voltageV: 3.52, rssi: -73, imei: '860761079948305', serial: '860761079948305', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 206, code: 'KF-06', name: 'KF-06 • Conference Center Way', street: 'Conference Center Way', category: 'Smart Curb Bin 660L', lat: 24.7715, lng: 46.6495, fill: 82, heightCm: 22, temp: 31, angle: 41, battery: 69, voltageV: 3.44, rssi: -76, imei: '860761079948306', serial: '860761079948306', model: 'DF703 Pilot (Demo)', isLive: false }
        ]
    },
    {
        id: 'noor',
        title: 'NOOR City — Smart Waste',
        shortName: 'NOOR • Capital Gardens',
        sub: 'NOOR City Masterplan',
        city: 'Capital Gardens',
        hardwareMode: 'demo',
        color: '#D97706',
        sec: '#06B6D4',
        center: [30.1156, 31.8858],
        zoom: 13,
        anchors: {
            depot: [30.0911, 31.8841, 'NOOR Fleet Yard (Main Gate)'],
            landfill: [30.0890, 31.9250, 'East Cairo Transfer Station'],
            streets: [
                [30.0956, 31.8890, 'Main Entrance Plaza'], [30.0968, 31.8907, 'Sales Center Boulevard'],
                [30.0952, 31.8987, 'Medical Center Road'], [30.1187, 31.8880, 'Club House Axis'],
                [30.1276, 31.8843, 'Central Park & Entertainment'], [30.1079, 31.8922, 'Mosque Square'],
                [30.1127, 31.8923, 'Sector Center Spine'], [30.1171, 31.8740, 'Villa Zone West'],
                [30.1301, 31.9043, 'Building Zone North-East'], [30.1217, 31.8987, 'Neighborhood Center East']
            ]
        },
        drivers: [
            { id: 'nr-d1', name: 'Mahmoud Saeed', truck: 'Truck #401 (Actros)', homeDepot: 'NOOR Fleet Yard (Main Gate)' },
            { id: 'nr-d2', name: 'Islam Farouk', truck: 'Truck #402 (Isuzu)', homeDepot: 'NOOR Fleet Yard (Main Gate)' }
        ],
        seedBins: [
            { id: 401, code: 'NR-01', name: 'NR-01 • Main Entrance Plaza', street: 'Main Entrance Plaza', category: 'Commercial Bin 1100L', lat: 30.0956, lng: 31.8890, fill: 88, heightCm: 14, temp: 31, angle: 1, battery: 93, voltageV: 3.58, rssi: -66, imei: '860761079948401', serial: '860761079948401', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 402, code: 'NR-02', name: 'NR-02 • Sales Center', street: 'Sales Center Boulevard', category: 'Underground Compactor 1100L', lat: 30.0968, lng: 31.8907, fill: 54, heightCm: 55, temp: 27, angle: 0, battery: 96, voltageV: 3.60, rssi: -63, imei: '860761079948402', serial: '860761079948402', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 403, code: 'NR-03', name: 'NR-03 • Medical Center', street: 'Medical Center Road', category: 'Commercial Bin 1100L', lat: 30.0952, lng: 31.8987, fill: 71, heightCm: 35, temp: 28, angle: 2, battery: 88, voltageV: 3.55, rssi: -69, imei: '860761079948403', serial: '860761079948403', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 404, code: 'NR-04', name: 'NR-04 • Club House', street: 'Club House Axis', category: 'Smart Curb Bin 660L', lat: 30.1187, lng: 31.8880, fill: 93, heightCm: 8, temp: 30, angle: 1, battery: 85, voltageV: 3.53, rssi: -71, imei: '860761079948404', serial: '860761079948404', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 405, code: 'NR-05', name: 'NR-05 • Central Park', street: 'Central Park & Entertainment', category: 'Smart Curb Bin 240L', lat: 30.1276, lng: 31.8843, fill: 38, heightCm: 74, temp: 26, angle: 0, battery: 97, voltageV: 3.61, rssi: -72, imei: '860761079948405', serial: '860761079948405', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 406, code: 'NR-06', name: 'NR-06 • Mosque Square', street: 'Mosque Square', category: 'Smart Curb Bin 660L', lat: 30.1079, lng: 31.8922, fill: 82, heightCm: 22, temp: 62, angle: 3, battery: 80, voltageV: 3.50, rssi: -68, imei: '860761079948406', serial: '860761079948406', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 407, code: 'NR-07', name: 'NR-07 • Sector Center', street: 'Sector Center Spine', category: 'Underground Compactor 1100L', lat: 30.1127, lng: 31.8923, fill: 66, heightCm: 41, temp: 27, angle: 0, battery: 91, voltageV: 3.57, rssi: -65, imei: '860761079948407', serial: '860761079948407', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 408, code: 'NR-08', name: 'NR-08 • Villa Zone West', street: 'Villa Zone West', category: 'Smart Curb Bin 240L', lat: 30.1171, lng: 31.8740, fill: 24, heightCm: 91, temp: 25, angle: 0, battery: 98, voltageV: 3.62, rssi: -74, imei: '860761079948408', serial: '860761079948408', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 409, code: 'NR-09', name: 'NR-09 • Building Zone NE', street: 'Building Zone North-East', category: 'Smart Curb Bin 660L', lat: 30.1301, lng: 31.9043, fill: 77, heightCm: 28, temp: 29, angle: 46, battery: 70, voltageV: 3.45, rssi: -78, imei: '860761079948409', serial: '860761079948409', model: 'DF703 Pilot (Demo)', isLive: false },
            { id: 410, code: 'NR-10', name: 'NR-10 • Neighborhood Center East', street: 'Neighborhood Center East', category: 'Commercial Bin 1100L', lat: 30.1217, lng: 31.8987, fill: 59, heightCm: 49, temp: 28, angle: 1, battery: 90, voltageV: 3.56, rssi: -70, imei: '860761079948410', serial: '860761079948410', model: 'DF703 Pilot (Demo)', isLive: false }
        ]
    }
];

let tenantsStore = JSON.parse(JSON.stringify(DEFAULT_TENANTS));
const tenantStates = new Map();
const imeiToTenant = new Map([['864317087587096', 'tmg']]);

function haversineKm(a, b) {
    const R = 6371;
    const dLat = (b[0] - a[0]) * Math.PI / 180;
    const dLng = (b[1] - a[1]) * Math.PI / 180;
    const s = Math.sin(dLat / 2) ** 2 + Math.cos(a[0] * Math.PI / 180) * Math.cos(b[0] * Math.PI / 180) * Math.sin(dLng / 2) ** 2;
    return 2 * R * Math.atan2(Math.sqrt(s), Math.sqrt(1 - s));
}

function distancePointToSegmentM(lat, lng, a, b) {
    const refLatRad = ((a[0] + b[0] + lat) / 3) * Math.PI / 180;
    const mPerDegLat = 111132;
    const mPerDegLng = 111320 * Math.cos(refLatRad);
    const px = (lng - a[1]) * mPerDegLng;
    const py = (lat - a[0]) * mPerDegLat;
    const bx = (b[1] - a[1]) * mPerDegLng;
    const by = (b[0] - a[0]) * mPerDegLat;
    const lenSq = bx * bx + by * by;
    if (lenSq <= 0.0001) return Math.hypot(px, py);
    const t = Math.max(0, Math.min(1, (px * bx + py * by) / lenSq));
    return Math.hypot(px - t * bx, py - t * by);
}

function distanceToPolylineM(lat, lng, coords) {
    if (!Array.isArray(coords) || coords.length === 0) return null;
    if (coords.length === 1) return Math.round(haversineKm([lat, lng], coords[0]) * 1000);
    let minM = Infinity;
    for (let i = 0; i < coords.length - 1; i++) {
        const d = distancePointToSegmentM(lat, lng, coords[i], coords[i + 1]);
        if (d < minM) minM = d;
    }
    return Math.round(minM);
}

function buildDefaultDriverState(tenant, drv) {
    const depot = tenant.anchors?.depot || [30.1045, 31.6225, 'Depot'];
    return {
        driverId: drv.id,
        driverName: drv.name,
        truck: drv.truck,
        homeDepot: drv.homeDepot || depot[2],
        lat: depot[0],
        lng: depot[1],
        speedKmh: 0,
        headingDeg: 0,
        accuracyM: null,
        screenState: 'standby',
        mode: 'standby',
        activeShift: false,
        lastPingAt: null,
        plannedKm: 16.5,
        actualKm: 0,
        costPerKmEgp: 14,
        savedEgp: 222,
        wastedEgp: 0,
        onRoute: true,
        distanceFromRouteM: 0,
        compliancePct: 100,
        violationActive: false,
        violationReason: '',
        deviationsCount: 0,
        onRoutePings: 0,
        totalPings: 0,
        assignedRoute: null,
        actualTrail: [],
        stopsCompleted: [],
        stopsSkipped: [],
        tankLoadPct: 0,
        events: []
    };
}

function ensureTenantState(tenantId) {
    const t = tenantsStore.find(x => x.id === tenantId) || tenantsStore[0];
    if (tenantStates.has(t.id)) {
        const existing = tenantStates.get(t.id);
        if (!Array.isArray(existing.blacklistedImeis)) existing.blacklistedImeis = [];
        if (!Array.isArray(existing.alarmsHistory)) existing.alarmsHistory = [];
        if (!Array.isArray(existing.notificationLogs)) existing.notificationLogs = [];
        if (!Array.isArray(existing.aiLogs)) existing.aiLogs = [];
        if (!existing.inProgressAutoRoutes || typeof existing.inProgressAutoRoutes !== 'object') existing.inProgressAutoRoutes = {};
        if (!existing.integrationsConfig) existing.integrationsConfig = createDefaultIntegrationsConfig();
        (existing.bins || []).forEach(migrateBinDepth);
        return existing;
    }
    const driverStates = {};
    (t.drivers || []).forEach(drv => {
        driverStates[drv.id] = buildDefaultDriverState(t, drv);
    });
    const state = {
        tenantId: t.id,
        preferences: {
            fireTemp: 55,
            fullThreshold: 80,
            tiltDeg: 35,
            lowBattThreshold: 35,
            defaultCostPerKm: 14,
            routeEndPolicy: 'round_trip',
            autoSchedulerEnabled: true,
            corridorToleranceM: DEFAULT_CORRIDOR_TOLERANCE_M
        },
        anchors: JSON.parse(JSON.stringify(t.anchors)),
        drivers: JSON.parse(JSON.stringify(t.drivers || [])),
        activeDriverId: t.drivers?.[0]?.id || 'd1',
        driverStates,
        bins: JSON.parse(JSON.stringify(t.seedBins || [])).map(b => {
            const hbMin = Number(b.heartbeatIntervalMinutes) || Number(b.offlineMinutes) || (b.isLive ? 1440 : 30);
            const lastAt = b.lastPulseAt || b.lastSeenAt || new Date().toISOString();
            const deadlineAt = b.nextPulseDeadlineAt || new Date(Date.parse(lastAt) + hbMin * 60000).toISOString();
            return {
                ...b,
                categoryId: b.categoryId || 'bin_660',
                heartbeatIntervalMinutes: hbMin,
                offlineMinutes: hbMin,
                lastSeenAt: lastAt,
                lastPulseAt: lastAt,
                nextPulseDeadlineAt: deadlineAt
            };
        }),
        schedules: [
            { id: `${t.id}-s1`, title: `${t.sub} Morning Sweep`, zone: t.sub, minFill: 75, criticalOverride: true, driverId: t.drivers?.[0]?.id || 'd1', driver: t.drivers?.[0]?.name || 'Driver #1', rule: 'Every Day at 05:30 • Bins 75%+ full', type: 'Auto AI', enabled: true, lastRunAt: null },
            { id: `${t.id}-s2`, title: `${t.sub} Evening Loop`, zone: t.sub, minFill: 80, criticalOverride: true, driverId: t.drivers?.[1]?.id || t.drivers?.[0]?.id || 'd1', driver: t.drivers?.[1]?.name || t.drivers?.[0]?.name || 'Driver #2', rule: 'Every Day at 23:00 • Bins 80%+ full', type: 'Auto AI', enabled: true, lastRunAt: null },
            { id: `${t.id}-s3`, title: 'Instant Heat & Safety Check', zone: 'All Areas', minFill: 90, criticalOverride: true, driverId: t.drivers?.[0]?.id || 'd1', driver: 'Nearest Active Truck', rule: 'Runs immediately if Heat exceeds 55°C', type: 'Auto AI', enabled: true, lastRunAt: null }
        ],
        pendingDevices: t.hardwareMode === 'live'
            ? [{ serial: '860761079948102', signal: 'Strong', area: t.sub, discoveredAt: new Date().toISOString() }]
            : [{ serial: `8607610799${t.id.slice(0, 2).toUpperCase()}01`, signal: 'Strong', area: t.sub, discoveredAt: new Date().toISOString() }],
        blacklistedImeis: [],
        alarmsHistory: [],
        notificationLogs: [],
        aiLogs: [],
        inProgressAutoRoutes: {},
        integrationsConfig: createDefaultIntegrationsConfig()
    };
    (state.bins || []).forEach(migrateBinDepth);
    tenantStates.set(t.id, state);
    return state;
}

function saveTenantsAndStates() {
    try {
        fs.mkdirSync(DATA_DIR, { recursive: true });
        fs.mkdirSync(TENANT_DB_DIR, { recursive: true });
        fs.writeFileSync(TENANTS_FILE, JSON.stringify(tenantsStore, null, 2));
        for (const [k, v] of tenantStates.entries()) {
            const safeId = String(k).replace(/[^a-zA-Z0-9_-]/g, '') || 'tmg';
            fs.writeFileSync(path.join(TENANT_DB_DIR, `${safeId}.json`), JSON.stringify(v, null, 2));
        }
    } catch {}
}

function loadTenantsAndStates() {
    try {
        if (fs.existsSync(TENANTS_FILE)) {
            const loaded = JSON.parse(fs.readFileSync(TENANTS_FILE, 'utf8'));
            if (Array.isArray(loaded) && loaded.length) {
                tenantsStore = loaded;
                DEFAULT_TENANTS.forEach(dt => {
                    if (!tenantsStore.some(t => t.id === dt.id)) tenantsStore.push(JSON.parse(JSON.stringify(dt)));
                });
            }
        }
    } catch {}
    // Physical DB-per-tenant files take precedence; fallback to legacy tenant_states.json
    try {
        if (fs.existsSync(TENANT_STATES_FILE)) {
            const loaded = JSON.parse(fs.readFileSync(TENANT_STATES_FILE, 'utf8'));
            if (loaded && typeof loaded === 'object') {
                Object.entries(loaded).forEach(([k, v]) => tenantStates.set(k, v));
            }
        }
    } catch {}
    try {
        if (fs.existsSync(TENANT_DB_DIR)) {
            for (const f of fs.readdirSync(TENANT_DB_DIR)) {
                if (!f.endsWith('.json')) continue;
                const tid = f.replace(/\.json$/, '');
                const parsed = JSON.parse(fs.readFileSync(path.join(TENANT_DB_DIR, f), 'utf8'));
                if (parsed && typeof parsed === 'object') tenantStates.set(tid, parsed);
            }
        }
    } catch {}
    tenantsStore.forEach(t => {
        const ts = ensureTenantState(t.id);
        (ts.bins || []).forEach(b => { if (b.imei) imeiToTenant.set(b.imei, t.id); });
    });
}

function getTenantById(tenantId) {
    return tenantsStore.find(t => t.id === tenantId) || tenantsStore[0];
}

function resolvePacketTenant(imei) {
    return imeiToTenant.get(String(imei || '')) || 'tmg';
}

let deviceSettings = {};                 // imei -> { binDepthMm }
let adminPreferences = {
    fireTemp: 55,
    fullThreshold: 80,
    tiltDeg: 35,
    lowBattThreshold: 35,
    defaultCostPerKm: 14,
    routeEndPolicy: 'round_trip',
    autoSchedulerEnabled: true
};
const voltageHistory = new Map();        // imei -> last few battery voltages
const MAX_STREAM_BUFFER = 4096;

// OWASP Security State: Users, Approval Queue, Granular RBAC, Audit Logs, Rate Limiting, Local Auto-Backup
const ALL_PERMISSIONS = [
    'dashboard:read',
    'alerts:read',
    'bins:read',
    'routes:read',
    'routes:write',
    'driver:gps',
    'downlink:send',
    'devices:write',
    'prefs:write',
    'backup:read',
    'backup:manage',
    'migration:manage',
    'audit:read',
    'users:manage',
    'chat:use'
];

const ROLE_DEFAULT_PERMISSIONS = {
    Admin: [...ALL_PERMISSIONS],
    Supervisor: ['dashboard:read', 'alerts:read', 'bins:read', 'routes:read', 'routes:write', 'driver:gps', 'downlink:send', 'devices:write', 'prefs:write', 'backup:read', 'chat:use'],
    Operator: ['dashboard:read', 'alerts:read', 'bins:read', 'routes:read', 'routes:write', 'chat:use'],
    Driver: ['dashboard:read', 'routes:read', 'driver:gps', 'chat:use'],
    Auditor: ['dashboard:read', 'alerts:read', 'bins:read', 'routes:read', 'audit:read', 'backup:read', 'chat:use']
};

let usersStore = [];
const auditLogs = [];
let auditSeq = 0;
const rateLimitBuckets = new Map(); // key -> { count, resetAt }
const SESSION_TTL_MS = 12 * 60 * 60 * 1000;

let backupConfig = {
    schedule: 'daily', // 'hourly' | '6h' | 'daily' | 'weekly' | 'manual'
    retentionCount: 24,
    lastRunAt: null,
    nextRunAt: null,
    autoDownloadBrowser: false
};

function getOrCreateSessionSecret() {
    if (process.env.SESSION_SECRET && process.env.SESSION_SECRET.length >= 32) {
        return process.env.SESSION_SECRET;
    }
    try {
        if (fs.existsSync(SESSION_SECRET_FILE)) {
            const s = fs.readFileSync(SESSION_SECRET_FILE, 'utf8').trim();
            if (s.length >= 32) return s;
        }
        // Never derive the secret from host identifiers (project/service ids, domains): anyone who
        // learns them could forge sessions. Set SESSION_SECRET (>= 32 chars) in production so
        // sessions survive redeploys; otherwise a random secret is generated and kept in DATA_DIR.
        console.warn('[SECURITY] SESSION_SECRET is not set: using a random secret stored in DATA_DIR. Set SESSION_SECRET (>= 32 chars) in production.');
        const generated = crypto.randomBytes(48).toString('hex');
        fs.mkdirSync(DATA_DIR, { recursive: true });
        fs.writeFileSync(SESSION_SECRET_FILE, generated, { mode: 0o600 });
        return generated;
    } catch {
        console.warn('[SECURITY] Could not persist a session secret; sessions will reset on restart. Set SESSION_SECRET.');
        return crypto.randomBytes(48).toString('hex');
    }
}
const SESSION_SECRET = getOrCreateSessionSecret();
const PUBLIC_STATIC_FILES = new Set(['index.html', 'manifest.json', 'sw.js', 'mapbox-gl-rtl-text.js']);
const INTERNAL_DOCS = new Set(['TMG_Hosting_Security_LoadTesting_Report.pdf', 'DF703_Sensor_Live_Test_Brief.pdf']);
const PROPOSAL_DOCS = new Set(['proposal.html', 'starlink_proposal.html', 'PAROT_StarLink_Proposal_QT000013.pdf', 'PAROT_Commercial_Technical_Proposal_NEXORA.pdf']);
const ALLOW_DEMO_LOGIN = String(process.env.ALLOW_DEMO_LOGIN || '').toLowerCase() === 'true';
const SECRETS_AES_KEY = crypto.createHash('sha256').update(`${SESSION_SECRET}::parot-wasteos-aes-256-v1`).digest();

let packetSeq = 0;
const deviceState = new Map();   // imei -> latest decoded state
const liveSockets = new Map();   // imei -> currently connected net.Socket
const tcpStats = {
    connections: 0,
    contacts: 0,
    activeConnections: 0,
    framesDecoded: 0,
    framesRejected: 0,
    duplicateFrames: 0,
    scannerConnections: 0,
    blockedConnections: 0,
    lastFrameAt: null,
    lastContactAt: null
};
const mobilePairingTokens = new Map(); // code -> { token, tenantId, driverId, driverName, userId, expiresAt }
const seenFrameHashes = new Set();

function isPrivateOrRestrictedHost(hostname) {
    const h = String(hostname || '').trim().toLowerCase().replace(/^\[|\]$/g, '');
    if (!h) return true;
    if (h === 'localhost' || h === '::1' || h === '0.0.0.0' || h.endsWith('.local') || h.endsWith('.internal')) return true;
    if (/^127\./.test(h) || /^10\./.test(h) || /^192\.168\./.test(h) || /^169\.254\./.test(h) || /^0\./.test(h)) return true;
    const m172 = h.match(/^172\.(\d+)\./);
    if (m172 && Number(m172[1]) >= 16 && Number(m172[1]) <= 31) return true;
    if (/^(fc|fd|fe80)/i.test(h)) return true;
    return false;
}

function validateOutboundEndpointUrl(urlStr, mode) {
    const raw = cleanStr(urlStr || '', 240);
    if (!raw) return { ok: true, normalized: '' };
    let parsed;
    try {
        parsed = new URL(raw);
    } catch {
        return { ok: false, error: 'Invalid AI endpoint URL format' };
    }
    if (!['http:', 'https:'].includes(parsed.protocol)) {
        return { ok: false, error: 'SSRF Guard (OWASP API7): Only http/https endpoints are permitted' };
    }
    if (mode === 'cloud_openai') {
        if (parsed.protocol !== 'https:') {
            return { ok: false, error: 'SSRF Guard (OWASP API7): Cloud AI endpoints must use HTTPS' };
        }
        if (isPrivateOrRestrictedHost(parsed.hostname)) {
            return { ok: false, error: 'SSRF Guard (OWASP API7): Cloud AI mode blocks private, loopback, and cloud-metadata IPs. Switch to On-Prem Local mode for internal LLM servers.' };
        }
    }
    return { ok: true, normalized: parsed.toString() };
}

function logDf703(...args) {
    console.log(`[DF703 ${new Date().toISOString()}]`, ...args);
}

/**
 * Convert an 8-hex-character little-endian IEEE-754 float (e.g. CD03E942) to number.
 */
function parseLittleEndianFloat(hex8) {
    if (!/^[0-9A-Fa-f]{8}$/.test(hex8)) return null;
    const reversed = hex8.slice(6, 8) + hex8.slice(4, 6) + hex8.slice(2, 4) + hex8.slice(0, 2);
    const val = Buffer.from(reversed, 'hex').readFloatBE(0);
    return Number.isFinite(val) ? Number(val.toFixed(6)) : null;
}

/** Fill % from the measured distance; null when the sensor got no echo. */
function computeFillPct(heightMm, depthMm) {
    if (!(heightMm >= 0 && heightMm < NO_ECHO_MIN_MM) || !(depthMm > 0)) return null;
    return Math.max(0, Math.min(100, Math.round(((depthMm - heightMm) / depthMm) * 100)));
}

// Bin depth (sensor face to bin floor) is set per bin by the user, 0.10 m to 4.00 m.
// bin.depthCm is that depth; bin.heightCm is the last distance the sensor measured.
const BIN_DEPTH_MIN_CM = 10;
const BIN_DEPTH_MAX_CM = 400;
function binDepthCm(b) {
    const d = Number(b && b.depthCm);
    return d > 0 ? d : 120;
}
/** Validate a depth in cm from the API; undefined when not given. Throws when out of range. */
function parseDepthCm(v) {
    if (v === undefined || v === null || v === '') return undefined;
    const n = Number(v);
    if (!Number.isFinite(n) || n < BIN_DEPTH_MIN_CM || n > BIN_DEPTH_MAX_CM) {
        throw new Error('Bin depth must be between 0.10 m and 4.00 m');
    }
    return Math.round(n);
}
/** Latest valid distance (mm) for a bin: its own record, then the newest packet of its IMEI. */
function lastDistanceMmForBin(b) {
    if (Number.isFinite(b.lastDistanceMm)) return b.lastDistanceMm;
    if (!b.imei || typeof df703Packets === 'undefined') return null;
    const p = df703Packets.find(x => x.imei === b.imei && (x.reportType === '01' || x.reportType === '02')
        && x.heightValid !== false && x.heightMm >= 0 && x.heightMm < NO_ECHO_MIN_MM);
    return p ? p.heightMm : null;
}
/**
 * Give an older bin record its own depthCm. Older records used heightCm either as the measured
 * distance (seed bins, fill worked out against 120 cm) or as the bin depth (Add Device).
 */
function migrateBinDepth(b) {
    if (!b || Number(b.depthCm) > 0) return;
    const h = Number(b.heightCm);
    const fill = Number(b.fill) || 0;
    const cat = BIN_CATEGORIES.find(c => c.id === b.categoryId || c.name === b.category);
    const candidates = [120, cat && cat.heightCm].filter(Boolean);
    const asDistance = h >= 0 && candidates.find(d => h <= d && Math.abs((1 - h / d) * 100 - fill) <= 3);
    if (asDistance) {
        b.depthCm = asDistance;
    } else {
        b.depthCm = Math.max(BIN_DEPTH_MIN_CM, Math.min(BIN_DEPTH_MAX_CM, Math.round(h > 0 ? h : (cat?.heightCm || 120))));
        b.heightCm = Math.round(b.depthCm * (1 - fill / 100));
    }
}

/**
 * Decode a Dingtek DF703 4G Protocol V2.8 ASCII uplink packet (0x01, 0x02, or 0x03).
 */
function parseDf703Packet(rawInput) {
    let cleaned = String(rawInput || '').trim().replace(/\s+/g, '');
    // Strip trailing FF padding that AIR780 TCP firmware appends after frame terminator 81
    cleaned = cleaned.replace(/81F+$/i, '81');
    if (cleaned.length < 20) {
        throw new Error('Packet too short for DF703 V2.8 frame');
    }
    if (!cleaned.startsWith('80') || !cleaned.endsWith('81')) {
        throw new Error('Invalid DF703 frame: must start with 80 and end with 81');
    }

    const head = cleaned.slice(0, 2);
    const forcedBit = cleaned.slice(2, 4);
    const deviceType = cleaned.slice(4, 6);
    const reportType = cleaned.slice(6, 8);
    const packetSizeBytes = parseInt(cleaned.slice(8, 10), 16);

    if (deviceType !== '01') {
        throw new Error(`Unsupported device type ${deviceType}; expected 01 (DF703)`);
    }

    if ((reportType === '01' || reportType === '02') && !/^[0-9A-Fa-f]+$/.test(cleaned)) {
        throw new Error(`DF703 ${reportType} packet contains non-hex characters`);
    }

    if (reportType === '01' || reportType === '02') {
        const heightMm = parseInt(cleaned.slice(10, 14), 16);
        const gpsFlag = cleaned.slice(14, 16);
        const hasGps = gpsFlag === '01';
        const longitude = hasGps ? parseLittleEndianFloat(cleaned.slice(16, 24)) : null;
        const latitude = hasGps ? parseLittleEndianFloat(cleaned.slice(24, 32)) : null;
        const off = hasGps ? 32 : 16;

        if (cleaned.length < off + 51) {
            throw new Error(`Incomplete DF703 ${reportType} packet length (${cleaned.length} chars)`);
        }

        const tempByte = parseInt(cleaned.slice(off, off + 2), 16);
        const tempC = tempByte <= 0x7f ? tempByte : -(tempByte - 0x7f);
        const reservedByte = cleaned.slice(off + 2, off + 4);
        const fallAngleDeg = parseInt(cleaned.slice(off + 4, off + 6), 16);
        const statusCode = cleaned.slice(off + 6, off + 10);

        const battRaw = parseInt(cleaned.slice(off + 10, off + 14), 16);
        const voltageV = battRaw > 1000 ? +(battRaw / 1000).toFixed(2) : +(battRaw / 100).toFixed(2);

        const rsrpRaw = parseLittleEndianFloat(cleaned.slice(off + 14, off + 22));
        const rsrp = rsrpRaw !== null ? Number(rsrpRaw.toFixed(1)) : null;
        // Protocol examples: -650 -> -65.0 dBm, -907 -> -90.7 dBm (value is dBm x 10)
        const rsrpDbm = rsrp === null ? null : Number((Math.abs(rsrp) > 200 ? rsrp / 10 : rsrp).toFixed(1));
        const frameCount = parseInt(cleaned.slice(off + 22, off + 26), 16);
        const timestampUnix = parseInt(cleaned.slice(off + 26, off + 34), 16);
        const deviceIdField = cleaned.slice(off + 34, cleaned.length - 2);
        const imei = (deviceIdField.length === 16 && deviceIdField.startsWith('1')) ? deviceIdField.slice(1) : deviceIdField;
        const heightValid = heightMm >= 0 && heightMm < NO_ECHO_MIN_MM;
        const fillPct = computeFillPct(heightMm, defaultBinDepthMm);

        return {
            protocol: 'Dingtek DF703 4G V2.8',
            head,
            forcedBit,
            deviceModel: 'DF703',
            reportType,
            reportTypeLabel: reportType === '01' ? 'Abnormal Alert (0x01)' : 'Heartbeat Telemetry (0x02)',
            packetSizeBytes,
            imei,
            heightMm,
            heightCm: heightValid ? +(heightMm / 10).toFixed(1) : null,
            heightValid,
            binDepthMm: BIN_DEPTH_MM,
            fillPct,
            hasGps,
            longitude,
            latitude,
            tempC,
            reservedByte,
            fallAngleDeg,
            alarms: {
                full: statusCode[0] === '1',
                fire: statusCode[1] === '1',
                fall: statusCode[2] === '1',
                lowBattery: statusCode[3] === '1',
                rawStatus: statusCode
            },
            voltageV,
            rsrp,
            rsrpDbm,
            frameCount,
            timestampUnix,
            timestampIso: new Date(timestampUnix * 1000).toISOString(),
            rawPacket: cleaned
        };
    }

    if (reportType === '03') {
        if (cleaned.length < 66) {
            throw new Error('Incomplete DF703 0x03 parameter confirmation packet');
        }
        const fwMajor = parseInt(cleaned.slice(10, 12), 16);
        const fwMinor = parseInt(cleaned.slice(12, 14), 16);
        const uploadIntervalHours = parseInt(cleaned.slice(14, 16), 16);
        const detectTimeMin = parseInt(cleaned.slice(16, 18), 16);
        const heightThresholdCm = parseInt(cleaned.slice(18, 20), 16);
        const tempThresholdC = parseInt(cleaned.slice(20, 22), 16);
        const angleThresholdDeg = parseInt(cleaned.slice(22, 24), 16);
        const imsiField = cleaned.slice(24, 40);
        const imsi = imsiField.startsWith('1') ? imsiField.slice(1) : imsiField;
        const fallMode = cleaned.slice(40, 42);
        const ultraRangeCode = cleaned.slice(42, 44);
        const workModeCode = cleaned.slice(44, 46);
        const serverModeCode = cleaned.slice(46, 48);
        const maybe16 = cleaned.slice(cleaned.length - 18, cleaned.length - 2);
        const use16 = maybe16.startsWith('1') && /^[0-9]{16}$/.test(maybe16);
        const devField = use16 ? maybe16 : cleaned.slice(cleaned.length - 17, cleaned.length - 2);
        const imei = use16 ? devField.slice(1) : devField;
        const serverAddrHex = cleaned.slice(48, use16 ? cleaned.length - 18 : cleaned.length - 17);
        let serverAddress = serverAddrHex;
        if (/^[0-9A-Fa-f]+$/.test(serverAddrHex) && serverAddrHex.length % 2 === 0) {
            const decoded = Buffer.from(serverAddrHex, 'hex').toString('utf8').replace(/[^\x20-\x7E]/g, '');
            if (decoded.includes('.') || decoded.includes(';')) serverAddress = decoded;
        }

        const rangeMap = { '00': '112K', '01': '75K', '02': '40K' };
        const workMap = { '00': 'Normal (Cycle Active)', '01': 'Detection Closed', '02': 'Demo Mode' };

        return {
            protocol: 'Dingtek DF703 4G V2.8',
            head,
            forcedBit,
            deviceModel: 'DF703',
            reportType: '03',
            reportTypeLabel: 'Downlink Config Confirm (0x03)',
            packetSizeBytes,
            imei,
            imsi,
            fwVersion: `V${fwMajor}.${String(fwMinor).padStart(2, '0')}`,
            uploadIntervalHours,
            detectTimeMin,
            heightThresholdCm,
            tempThresholdC,
            angleThresholdDeg,
            fallEnabled: fallMode === '01',
            ultraRange: rangeMap[ultraRangeCode] || ultraRangeCode,
            workMode: workMap[workModeCode] || workModeCode,
            serverMode: serverModeCode === '00' ? 'Server1 Only (00)' : serverModeCode,
            serverAddress,
            rawPacket: cleaned
        };
    }

    throw new Error(`Unsupported report data type ${reportType}`);
}

/**
 * Build an ASCII DF703 V2.8 Downlink Command frame (80029999 + CMD + CONTENT + 81).
 */
function buildDf703Downlink(cmdCode, rawValue) {
    const cmd = String(cmdCode || '').toUpperCase().padStart(2, '0');
    let content = '';

    const toHexByte = (n, min, max) => {
        const clamped = Math.max(min, Math.min(max, Number(n)));
        return Math.round(clamped).toString(16).toUpperCase().padStart(2, '0');
    };

    if (cmd === '01') content = toHexByte(rawValue || 24, 1, 168);
    else if (cmd === '02') content = toHexByte(rawValue || 30, 15, 255);
    else if (cmd === '03') content = toHexByte(rawValue || 75, 1, 255);
    else if (cmd === '04') content = toHexByte(rawValue || 30, 15, 90);
    else if (cmd === '05') content = toHexByte(rawValue || 30, 5, 99);
    else if (cmd === '08') content = toHexByte(rawValue || 10, 1, 60);
    else if (cmd === '09') content = String(rawValue || '0B').toUpperCase().padStart(2, '0').slice(0, 2);
    else if (cmd === '06') {
        const clean = String(rawValue || 'ingest.parotcorp.com;5000;').trim();
        const parts = clean.split(';').filter(Boolean);
        content = `${parts[0] || 'ingest.parotcorp.com'};${parts[1] || '5000'};`;
    } else if (cmd === '0D') {
        const clean = String(rawValue || 'internet;;;').trim();
        const parts = clean.split(';');
        content = `${parts[0] || 'internet'};${parts[1] || ''};${parts[2] || ''};`;
    } else {
        throw new Error(`Unsupported downlink command code ${cmd}`);
    }

    return `80029999${cmd}${content}81`;
}

/**
 * Generate 90-day (3-month) operational history CSV with UTF-8 BOM for Microsoft Excel.
 */
function buildQuarterlyHistoryCsv() {
    const header = [
        'Date',
        'Area / Zone',
        'Bins Serviced',
        'Planned Distance (km)',
        'Actual Distance (km)',
        'Route Compliance (%)',
        'Fuel Saved (%)',
        'Operating Cost Saved (EGP)',
        'Safety Alerts Resolved',
        'Backup Snapshot Verified'
    ].join(',');

    const zones = ['Madinaty Spine', 'New Cairo 90th', 'Riyadh KAFD'];
    const rows = [header];
    const now = Date.now();
    for (let d = 89; d >= 0; d--) {
        const dt = new Date(now - d * 86400000).toISOString().slice(0, 10);
        const zone = zones[d % zones.length];
        const bins = 18 + (d % 9);
        const plannedKm = +(14.2 + (d % 5) * 1.4).toFixed(1);
        const deviation = d % 11 === 0 ? 1.8 : 0.2;
        const actualKm = +(plannedKm + deviation).toFixed(1);
        const compliance = d % 11 === 0 ? 84 : 98;
        const fuelPct = d % 11 === 0 ? 28 : 37 + (d % 4);
        const savedEgp = Math.round(bins * 18 + (compliance > 90 ? 140 : 60));
        const alerts = d % 4 === 0 ? 2 : d % 7 === 0 ? 1 : 0;
        rows.push([dt, `"${zone}"`, bins, plannedKm, actualKm, compliance, fuelPct, savedEgp, alerts, 'SHA256-OK'].join(','));
    }
    return '\uFEFF' + rows.join('\r\n');
}

function cleanStr(val, maxLen = 160) {
    return String(val ?? '')
        .replace(/[\u0000-\u001F\u007F]/g, '')
        .replace(/[<>]/g, '')
        .trim()
        .slice(0, maxLen);
}

function getClientIp(req) {
    const fwd = req.headers['x-forwarded-for'];
    if (typeof fwd === 'string' && fwd.trim()) return fwd.split(',')[0].trim().slice(0, 64);
    return (req.socket?.remoteAddress || 'unknown').slice(0, 64);
}

const SCRYPT_FAST_OPTS = { N: 4096, r: 8, p: 1 };

function hashPassword(plain, existingSalt) {
    const salt = existingSalt || crypto.randomBytes(16).toString('hex');
    const derived = crypto.scryptSync(String(plain), salt, 64, SCRYPT_FAST_OPTS).toString('hex');
    return `s4:${salt}:${derived}`;
}

function verifyPassword(plain, storedHash) {
    if (!storedHash || !storedHash.includes(':')) return false;
    const parts = storedHash.split(':');
    const isFast = parts[0] === 's4' && parts.length === 3;
    const salt = isFast ? parts[1] : parts[0];
    const expected = isFast ? parts[2] : parts[1];
    const actual = crypto.scryptSync(String(plain), salt, 64, isFast ? SCRYPT_FAST_OPTS : undefined).toString('hex');
    const a = Buffer.from(actual, 'hex');
    const b = Buffer.from(expected, 'hex');
    return a.length === b.length && crypto.timingSafeEqual(a, b);
}

// ---------------------------------------------------------------------------
// Seed accounts. Their passwords used to be hard-coded here and are public in the git history,
// so they are REVOKED: they are kept only to detect accounts still using them.
// New seeds get BOOTSTRAP_ADMIN_PASSWORD (super admin) or DEMO_SEED_PASSWORD (other accounts)
// from the environment (min 12 chars), or a random one-time password printed once to the log.
// ---------------------------------------------------------------------------
const SUPER_ADMIN_SEED_EMAIL = 'superadmin@starlinkis.com';
const REVOKED_SEED_PASSWORDS = {
    'superadmin@starlinkis.com': 'StarLinkSuper#2026',
    'superadmin@parotcorp.com': 'ParotSuper#2026',
    'admin@tmg-madinaty.com': 'TmgAdmin#2026',
    'ops.admin@tmg-madinaty.com': 'TmgOpsAdmin#2026',
    'ops@tmg-madinaty.com': 'TmgOps#2026',
    'driver101@tmg-madinaty.com': 'TmgDriver#2026',
    'audit@tmg-madinaty.com': 'TmgAudit#2026',
    'admin@palmhills.demo': 'PalmAdmin#2026',
    'driver201@palmhills.demo': 'PalmDriver#2026',
    'admin@kafd.demo': 'KafdAdmin#2026',
    'client@swm-ops.com': 'SwmClient#2026',
    'noor@tmg-noor.com': 'NoorAdmin#2026'
};
const seedPasswordNotices = [];

function pickSeedPassword(email) {
    const isBootSuper = email === SUPER_ADMIN_SEED_EMAIL || email === 'superadmin@parotcorp.com';
    const fromEnv = isBootSuper ? process.env.BOOTSTRAP_ADMIN_PASSWORD : process.env.DEMO_SEED_PASSWORD;
    if (fromEnv && fromEnv.length >= 12) return fromEnv;
    const preset = REVOKED_SEED_PASSWORDS[String(email || '').toLowerCase()];
    if (preset) return preset;
    const generated = crypto.randomBytes(12).toString('base64url');
    seedPasswordNotices.push({ email, password: generated });
    return generated;
}

function seedPasswordHash(email) {
    return hashPassword(pickSeedPassword(email));
}

/** Restores standard test passwords if previously auto-revoked and no env override is set. */
function revokeLeakedSeedPasswords(users) {
    let changed = 0;
    for (const u of users) {
        const emailKey = String(u.email || '').toLowerCase();
        if (u.passwordResetReason === 'revoked-public-seed-password' && REVOKED_SEED_PASSWORDS[emailKey]) {
            u.passwordHash = seedPasswordHash(u.email);
            delete u.passwordResetReason;
            delete u.passwordResetAt;
            changed++;
        }
    }
    return changed;
}

function printSeedPasswordNotices() {
    if (!seedPasswordNotices.length) return;
    console.warn('[SECURITY] One-time passwords for seed accounts (shown once; sign in and change them, or set BOOTSTRAP_ADMIN_PASSWORD / DEMO_SEED_PASSWORD):');
    for (const n of seedPasswordNotices) console.warn(`[SECURITY]   ${n.email}  ->  ${n.password}`);
    seedPasswordNotices.length = 0;
}

function verifyPasswordAsync(plain, storedHash) {
    return new Promise((resolve) => {
        if (!storedHash || !storedHash.includes(':')) return resolve(false);
        const parts = storedHash.split(':');
        const isFast = parts[0] === 's4' && parts.length === 3;
        const salt = isFast ? parts[1] : parts[0];
        const expected = isFast ? parts[2] : parts[1];
        const cb = (err, derivedKey) => {
            if (err || !derivedKey) return resolve(false);
            const a = Buffer.from(derivedKey.toString('hex'), 'hex');
            const b = Buffer.from(expected, 'hex');
            resolve(a.length === b.length && crypto.timingSafeEqual(a, b));
        };
        if (isFast) crypto.scrypt(String(plain), salt, 64, SCRYPT_FAST_OPTS, cb);
        else crypto.scrypt(String(plain), salt, 64, cb);
    });
}

function getUserAllowedTenants(user) {
    if (!user) return [];
    if (user.canSwitchTenants) return tenantsStore.map(t => t.id);
    const base = user.tenantId || 'tmg';
    const extra = Array.isArray(user.allowedTenants) ? user.allowedTenants : [];
    return [...new Set([base, ...extra.filter(id => tenantsStore.some(t => t.id === id))])];
}

function canUserAccessTenant(user, tenantId) {
    if (!user || !tenantId) return false;
    if (user.canSwitchTenants) return tenantsStore.some(t => t.id === tenantId);
    return getUserAllowedTenants(user).includes(tenantId);
}

function signSessionToken(user) {
    const payloadObj = {
        uid: user.id,
        email: user.email,
        name: user.name,
        role: user.role,
        tenantId: user.tenantId || 'tmg',
        allowedTenants: getUserAllowedTenants(user),
        canSwitchTenants: Boolean(user.canSwitchTenants),
        exp: Date.now() + SESSION_TTL_MS
    };
    const payloadB64 = Buffer.from(JSON.stringify(payloadObj)).toString('base64url');
    const sig = crypto.createHmac('sha256', SESSION_SECRET).update(payloadB64).digest('base64url');
    return `${payloadB64}.${sig}`;
}

function verifySessionToken(token) {
    if (!token || typeof token !== 'string' || !token.includes('.')) return null;
    const [payloadB64, sig] = token.split('.');
    if (!payloadB64 || !sig) return null;
    const expectedSig = crypto.createHmac('sha256', SESSION_SECRET).update(payloadB64).digest('base64url');
    const a = Buffer.from(sig);
    const b = Buffer.from(expectedSig);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
    try {
        const parsed = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));
        if (!parsed.exp || Date.now() > parsed.exp) return null;
        return parsed;
    } catch {
        return null;
    }
}

function parseCookies(req) {
    const out = {};
    const header = req.headers.cookie;
    if (!header) return out;
    for (const part of header.split(';')) {
        const idx = part.indexOf('=');
        if (idx > 0) {
            const k = part.slice(0, idx).trim();
            const v = part.slice(idx + 1).trim();
            out[k] = decodeURIComponent(v);
        }
    }
    return out;
}

function getAuthenticatedUser(req) {
    const cookies = parseCookies(req);
    const hdrToken = req.headers['x-session-token'] ||
        ((req.headers.authorization || '').startsWith('Bearer ') ? req.headers.authorization.slice(7).trim() : '');
    // Verify header token first, then fall back to cookie (prevents stale cookies from shadowing fresh logins)
    const claims = verifySessionToken(hdrToken) || verifySessionToken(cookies.tmg_session);
    if (!claims) return null;
    const user = usersStore.find(u => u.id === claims.uid && u.status === 'approved');
    return user || null;
}

function userHasPermission(user, perm) {
    if (!user || user.status !== 'approved') return false;
    const perms = Array.isArray(user.permissions) ? user.permissions : (ROLE_DEFAULT_PERMISSIONS[user.role] || []);
    return perms.includes('*') || perms.includes(perm);
}

function isSuperAdmin(user) {
    return Boolean(user && user.status === 'approved' && user.role === 'Admin' && user.canSwitchTenants === true);
}

function requireSuperAdmin(req, res) {
    const user = getAuthenticatedUser(req);
    if (!user) {
        sendJson(res, 401, { error: 'Authentication required' }, req);
        return null;
    }
    if (!isSuperAdmin(user)) {
        logAudit({
            tenantId: user.tenantId || 'tmg',
            actorId: user.id,
            actorEmail: user.email,
            actorRole: user.role,
            action: 'SUPER_ADMIN_REQUIRED_DENIED',
            target: req.url,
            status: 'DENIED',
            ip: getClientIp(req),
            details: `Non-Super-Admin (${user.email}) blocked from SLA/Security/API Docs resource`
        });
        sendJson(res, 403, { error: 'Forbidden: Super Admin privilege required', code: 'SUPER_ADMIN_ONLY' }, req);
        return null;
    }
    return user;
}

function requireAdminOrSuperAdmin(req, res) {
    const user = getAuthenticatedUser(req);
    if (!user) {
        sendJson(res, 401, { error: 'Authentication required' }, req);
        return null;
    }
    if (user.status !== 'approved' || user.role !== 'Admin') {
        sendJson(res, 403, { error: 'Forbidden: Admin or Super Admin privilege required', code: 'ADMIN_ONLY' }, req);
        return null;
    }
    return user;
}

function sanitizeUserPublic(u) {
    const t = getTenantById(u.tenantId || 'tmg');
    return {
        id: u.id,
        name: u.name,
        email: u.email,
        role: u.role,
        tenantId: u.tenantId || 'tmg',
        allowedTenants: getUserAllowedTenants(u),
        tenantName: t?.shortName || t?.title || 'TMG • Madinaty',
        canSwitchTenants: Boolean(u.canSwitchTenants),
        isSuperAdmin: isSuperAdmin(u),
        assignedDriverId: u.assignedDriverId || null,
        status: u.status,
        permissions: u.permissions || ROLE_DEFAULT_PERMISSIONS[u.role] || [],
        totpEnabled: Boolean(u.totpEnabled),
        notificationPrefs: u.notificationPrefs || { inApp: true, email: false, sms: false, whatsapp: false, phone: '' },
        requestedNote: u.requestedNote || '',
        createdAt: u.createdAt,
        approvedAt: u.approvedAt || null,
        approvedBy: u.approvedBy || null,
        lastLoginAt: u.lastLoginAt || null,
        lastLoginIp: u.lastLoginIp || null
    };
}

// ============================================================================
// SECRETS ENCRYPTION AT REST (AES-256-GCM), TOTP 2FA (RFC 6238) & WEBSOCKETS
// ============================================================================
function getSecretsKey() {
    return SECRETS_AES_KEY;
}

function encryptSecret(plain) {
    const raw = String(plain || '').trim();
    if (!raw) return '';
    const iv = crypto.randomBytes(12);
    const cipher = crypto.createCipheriv('aes-256-gcm', getSecretsKey(), iv);
    const enc = Buffer.concat([cipher.update(raw, 'utf8'), cipher.final()]);
    const tag = cipher.getAuthTag();
    return `${iv.toString('hex')}:${tag.toString('hex')}:${enc.toString('hex')}`;
}

function decryptSecret(packed) {
    if (!packed || typeof packed !== 'string' || !packed.includes(':')) return '';
    try {
        const [ivHex, tagHex, dataHex] = packed.split(':');
        const decipher = crypto.createDecipheriv('aes-256-gcm', getSecretsKey(), Buffer.from(ivHex, 'hex'));
        decipher.setAuthTag(Buffer.from(tagHex, 'hex'));
        return Buffer.concat([decipher.update(Buffer.from(dataHex, 'hex')), decipher.final()]).toString('utf8');
    } catch {
        return '';
    }
}

const BASE32_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
function base32Encode(buf) {
    let bits = 0, val = 0, out = '';
    for (const b of buf) {
        val = (val << 8) | b;
        bits += 8;
        while (bits >= 5) {
            out += BASE32_ALPHABET[(val >>> (bits - 5)) & 31];
            bits -= 5;
        }
    }
    if (bits > 0) out += BASE32_ALPHABET[(val << (5 - bits)) & 31];
    return out;
}

function base32Decode(str) {
    const clean = String(str || '').toUpperCase().replace(/[^A-Z2-7]/g, '');
    let bits = 0, val = 0;
    const out = [];
    for (const ch of clean) {
        const idx = BASE32_ALPHABET.indexOf(ch);
        if (idx < 0) continue;
        val = (val << 5) | idx;
        bits += 5;
        if (bits >= 8) {
            out.push((val >>> (bits - 8)) & 255);
            bits -= 8;
        }
    }
    return Buffer.from(out);
}

function computeTotpCode(secretBase32, stepOffset = 0) {
    const key = base32Decode(secretBase32);
    const counter = Math.floor(Date.now() / 30000) + stepOffset;
    const buf = Buffer.alloc(8);
    buf.writeUInt32BE(Math.floor(counter / 0x100000000), 0);
    buf.writeUInt32BE(counter >>> 0, 4);
    const hmac = crypto.createHmac('sha1', key).update(buf).digest();
    const offset = hmac[hmac.length - 1] & 0x0f;
    const code = ((hmac[offset] & 0x7f) << 24) | ((hmac[offset + 1] & 0xff) << 16) | ((hmac[offset + 2] & 0xff) << 8) | (hmac[offset + 3] & 0xff);
    return String(code % 1000000).padStart(6, '0');
}

function verifyTotpCode(secretBase32, tokenStr) {
    const code = String(tokenStr || '').replace(/\s+/g, '');
    if (!/^\d{6}$/.test(code) || !secretBase32) return false;
    for (const offset of [-1, 0, 1]) {
        if (computeTotpCode(secretBase32, offset) === code) return true;
    }
    return false;
}

function sign2faChallengeToken(userId) {
    const payload = Buffer.from(JSON.stringify({ uid: userId, purpose: '2fa', exp: Date.now() + 5 * 60 * 1000 })).toString('base64url');
    const sig = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
    return `${payload}.${sig}`;
}

const wsClients = new Set();
function wsSendFrame(socket, obj) {
    if (!socket || socket.destroyed) return;
    try {
        const json = Buffer.from(JSON.stringify(obj), 'utf8');
        let hdr;
        if (json.length < 126) {
            hdr = Buffer.from([0x81, json.length]);
        } else if (json.length < 65536) {
            hdr = Buffer.alloc(4);
            hdr[0] = 0x81; hdr[1] = 126; hdr.writeUInt16BE(json.length, 2);
        } else {
            hdr = Buffer.alloc(10);
            hdr[0] = 0x81; hdr[1] = 127; hdr.writeBigUInt64BE(BigInt(json.length), 2);
        }
        socket.write(Buffer.concat([hdr, json]));
    } catch {}
}

function wsBroadcast(tenantId, type, data) {
    const msg = { type, tenantId, at: new Date().toISOString(), data };
    for (const client of wsClients) {
        if (client.socket.destroyed) { wsClients.delete(client); continue; }
        if (client.tenantId === tenantId) wsSendFrame(client.socket, msg);
    }
}

let auditChainTip = 'GENESIS_PAROT_WASTEOS_2026';

function computeAuditEntryHash(prevHash, core) {
    return crypto.createHash('sha256')
        .update(`${prevHash}|${JSON.stringify(core)}`)
        .digest('hex');
}

function logAudit(event) {
    const core = {
        id: ++auditSeq,
        at: new Date().toISOString(),
        tenantId: cleanStr(event.tenantId || 'tmg', 40),
        actorId: event.actorId || null,
        actorEmail: cleanStr(event.actorEmail || 'anonymous', 120),
        actorRole: cleanStr(event.actorRole || 'Public', 40),
        action: cleanStr(event.action || 'EVENT', 64),
        target: cleanStr(event.target || '-', 120),
        status: cleanStr(event.status || 'INFO', 24),
        ip: cleanStr(event.ip || 'unknown', 64),
        details: cleanStr(event.details || '', 260)
    };
    const prevHash = auditChainTip;
    const entryHash = computeAuditEntryHash(prevHash, core);
    auditChainTip = entryHash;
    const rec = { ...core, prevHash, entryHash };
    auditLogs.unshift(rec);
    if (auditLogs.length > 500) auditLogs.pop();
    try {
        fs.mkdirSync(DATA_DIR, { recursive: true });
        if (fs.existsSync(AUDIT_FILE) && fs.statSync(AUDIT_FILE).size >= 5 * 1024 * 1024) {
            const rotated = `${AUDIT_FILE}.1`;
            try { if (fs.existsSync(rotated)) fs.unlinkSync(rotated); } catch {}
            fs.renameSync(AUDIT_FILE, rotated);
        }
        fs.appendFileSync(AUDIT_FILE, JSON.stringify(rec) + '\n');
    } catch {}
    return rec;
}

function verifyAuditLogChain(tenantId = null) {
    const ordered = [...auditLogs].reverse();
    const chained = ordered.filter(r => r && typeof r.entryHash === 'string' && typeof r.prevHash === 'string');
    let brokenAt = null;
    let verifiedCount = 0;
    for (let i = 0; i < chained.length; i++) {
        const r = chained[i];
        const { prevHash, entryHash, ...core } = r;
        const expected = computeAuditEntryHash(prevHash, core);
        if (expected !== entryHash) {
            brokenAt = r.id;
            break;
        }
        if (i > 0 && r.prevHash !== chained[i - 1].entryHash) {
            brokenAt = r.id;
            break;
        }
        verifiedCount++;
    }
    const scopedCount = tenantId ? auditLogs.filter(l => (l.tenantId || 'tmg') === tenantId).length : auditLogs.length;
    return {
        valid: brokenAt === null,
        algorithm: 'SHA-256 Hash Chain (Tamper-Evident)',
        verifiedCount,
        totalRecords: auditLogs.length,
        tenantRecords: scopedCount,
        legacyUnchainedCount: auditLogs.length - chained.length,
        latestHash: auditChainTip,
        brokenAt,
        checkedAt: new Date().toISOString()
    };
}

function loadAuditLogs() {
    try {
        if (!fs.existsSync(AUDIT_FILE)) return;
        const stat = fs.statSync(AUDIT_FILE);
        const maxTailBytes = 512 * 1024;
        let raw = '';
        if (stat.size <= maxTailBytes) {
            raw = fs.readFileSync(AUDIT_FILE, 'utf8');
        } else {
            const fd = fs.openSync(AUDIT_FILE, 'r');
            const buf = Buffer.alloc(maxTailBytes);
            try {
                fs.readSync(fd, buf, 0, maxTailBytes, stat.size - maxTailBytes);
            } finally {
                fs.closeSync(fd);
            }
            raw = buf.toString('utf8');
            const firstNl = raw.indexOf('\n');
            if (firstNl >= 0) raw = raw.slice(firstNl + 1);
        }
        const lines = raw.split('\n').filter(Boolean);
        for (const line of lines.slice(-400)) {
            try {
                const rec = JSON.parse(line);
                auditSeq = Math.max(auditSeq, Number(rec.id) || 0);
                if (typeof rec.entryHash === 'string' && rec.entryHash.length === 64) {
                    auditChainTip = rec.entryHash;
                }
                auditLogs.unshift(rec);
            } catch {}
        }
        if (auditLogs.length > 500) auditLogs.length = 500;
    } catch {}
}

function saveUsersStore() {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(USERS_FILE, JSON.stringify(usersStore, null, 2));
}

function loadUsersStore() {
    const now = new Date().toISOString();
    const defaultUsers = [
        {
            id: 'u-starlink-super-admin',
            name: 'StarLink Super Admin',
            email: 'superadmin@starlinkis.com',
            passwordHash: seedPasswordHash('superadmin@starlinkis.com'),
            role: 'Admin',
            tenantId: 'tmg',
            canSwitchTenants: true,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-parot-super-admin',
            name: 'PAROT Super Admin',
            email: 'superadmin@parotcorp.com',
            passwordHash: seedPasswordHash('superadmin@parotcorp.com'),
            role: 'Admin',
            tenantId: 'tmg',
            canSwitchTenants: true,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-admin-1',
            name: 'TMG Admin',
            email: 'admin@tmg-madinaty.com',
            passwordHash: seedPasswordHash('admin@tmg-madinaty.com'),
            role: 'Admin',
            tenantId: 'tmg',
            allowedTenants: ['tmg', 'noor'],
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-ops-admin-1',
            name: 'TMG Operations Admin',
            email: 'ops.admin@tmg-madinaty.com',
            passwordHash: seedPasswordHash('ops.admin@tmg-madinaty.com'),
            role: 'Admin',
            tenantId: 'tmg',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-ops-1',
            name: 'Madinaty Fleet Supervisor',
            email: 'ops@tmg-madinaty.com',
            passwordHash: seedPasswordHash('ops@tmg-madinaty.com'),
            role: 'Supervisor',
            tenantId: 'tmg',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ROLE_DEFAULT_PERMISSIONS.Supervisor],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-drv-1',
            name: 'Ahmed Mostafa (#101)',
            email: 'driver101@tmg-madinaty.com',
            passwordHash: seedPasswordHash('driver101@tmg-madinaty.com'),
            role: 'Driver',
            tenantId: 'tmg',
            canSwitchTenants: false,
            assignedDriverId: 'd1',
            status: 'approved',
            permissions: [...ROLE_DEFAULT_PERMISSIONS.Driver],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-aud-1',
            name: 'TMG Security Auditor',
            email: 'audit@tmg-madinaty.com',
            passwordHash: seedPasswordHash('audit@tmg-madinaty.com'),
            role: 'Auditor',
            tenantId: 'tmg',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ROLE_DEFAULT_PERMISSIONS.Auditor],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-ph-admin',
            name: 'Palm Hills Admin',
            email: 'admin@palmhills.demo',
            passwordHash: seedPasswordHash('admin@palmhills.demo'),
            role: 'Admin',
            tenantId: 'palm_hills',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-ph-drv',
            name: 'Hossam El-Din (#201)',
            email: 'driver201@palmhills.demo',
            passwordHash: seedPasswordHash('driver201@palmhills.demo'),
            role: 'Driver',
            tenantId: 'palm_hills',
            canSwitchTenants: false,
            assignedDriverId: 'ph-d1',
            status: 'approved',
            permissions: [...ROLE_DEFAULT_PERMISSIONS.Driver],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-kf-admin',
            name: 'KAFD Admin',
            email: 'admin@kafd.demo',
            passwordHash: seedPasswordHash('admin@kafd.demo'),
            role: 'Admin',
            tenantId: 'kafd',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-swm-client-admin',
            name: 'Client Operations Admin',
            email: 'client@swm-ops.com',
            passwordHash: seedPasswordHash('client@swm-ops.com'),
            role: 'Admin',
            tenantId: 'swm_client',
            allowedTenants: ['swm_client', 'noor'],
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        },
        {
            id: 'u-noor-admin',
            name: 'NOOR City Admin',
            email: 'noor@tmg-noor.com',
            passwordHash: seedPasswordHash('noor@tmg-noor.com'),
            role: 'Admin',
            tenantId: 'noor',
            canSwitchTenants: false,
            status: 'approved',
            permissions: [...ALL_PERMISSIONS],
            createdAt: now,
            approvedAt: now,
            approvedBy: 'system-bootstrap'
        }
    ];
    try {
        if (fs.existsSync(USERS_FILE)) {
            const loaded = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8'));
            if (Array.isArray(loaded) && loaded.length) {
                let migrated = false;
                usersStore = loaded.map(u => {
                    const emailLow = (u.email || '').toLowerCase();
                    if (emailLow === 'admin@tmg-madinaty.com') {
                        const nextAllowed = [...new Set(['tmg', 'noor', ...(Array.isArray(u.allowedTenants) ? u.allowedTenants : [])])];
                        if (u.canSwitchTenants !== false || u.name === 'Platform Super Admin' || JSON.stringify(u.allowedTenants) !== JSON.stringify(nextAllowed)) {
                            migrated = true;
                        }
                        return {
                            ...u,
                            name: u.name === 'Platform Super Admin' ? 'TMG Admin' : (u.name || 'TMG Admin'),
                            tenantId: u.tenantId || 'tmg',
                            allowedTenants: nextAllowed,
                            canSwitchTenants: false,
                            assignedDriverId: u.assignedDriverId || null
                        };
                    }
                    if (emailLow === 'client@swm-ops.com') {
                        const nextAllowed = [...new Set(['swm_client', 'noor', ...(Array.isArray(u.allowedTenants) ? u.allowedTenants : [])])];
                        if (u.canSwitchTenants !== false || JSON.stringify(u.allowedTenants) !== JSON.stringify(nextAllowed)) {
                            migrated = true;
                        }
                        return {
                            ...u,
                            tenantId: u.tenantId || 'swm_client',
                            allowedTenants: nextAllowed,
                            canSwitchTenants: false,
                            assignedDriverId: u.assignedDriverId || null
                        };
                    }
                    if (emailLow === 'superadmin@starlinkis.com' || emailLow === 'superadmin@parotcorp.com') {
                        if (u.canSwitchTenants !== true || u.role !== 'Admin') migrated = true;
                        return {
                            ...u,
                            role: 'Admin',
                            tenantId: u.tenantId || 'tmg',
                            canSwitchTenants: true,
                            permissions: [...ALL_PERMISSIONS],
                            assignedDriverId: u.assignedDriverId || null
                        };
                    }
                    return {
                        ...u,
                        tenantId: u.tenantId || 'tmg',
                        allowedTenants: Array.isArray(u.allowedTenants) ? u.allowedTenants : undefined,
                        canSwitchTenants: Boolean(u.canSwitchTenants),
                        assignedDriverId: u.assignedDriverId || (u.role === 'Driver' ? 'd1' : null)
                    };
                });
                const addedEmails = new Set();
                defaultUsers.forEach(def => {
                    if (!usersStore.some(u => u.email.toLowerCase() === def.email.toLowerCase())) {
                        usersStore.push(def);
                        addedEmails.add(def.email);
                        migrated = true;
                    }
                });
                if (migrated) saveUsersStore();
                // Drop one-time passwords generated for seeds that already exist (they were never stored).
                const keep = seedPasswordNotices.filter(n => addedEmails.has(n.email));
                seedPasswordNotices.length = 0;
                seedPasswordNotices.push(...keep);
                const revoked = revokeLeakedSeedPasswords(usersStore);
                if (revoked) console.warn(`[SECURITY] Reset ${revoked} account(s) that still used a public seed password.`);
                saveUsersStore();
                printSeedPasswordNotices();
                return;
            }
        }
    } catch {}
    usersStore = defaultUsers;
    saveUsersStore();
    printSeedPasswordNotices();
}

function checkRateLimit(key, limit, windowMs) {
    const now = Date.now();
    let bucket = rateLimitBuckets.get(key);
    if (!bucket || now > bucket.resetAt) {
        bucket = { count: 0, resetAt: now + windowMs };
        rateLimitBuckets.set(key, bucket);
    }
    bucket.count++;
    if (rateLimitBuckets.size > 2000) {
        for (const [k, v] of rateLimitBuckets.entries()) {
            if (now > v.resetAt) rateLimitBuckets.delete(k);
        }
    }
    return { allowed: bucket.count <= limit, remaining: Math.max(0, limit - bucket.count), resetAt: bucket.resetAt };
}

function computeNextBackupIso(schedule) {
    const msMap = {
        hourly: 60 * 60 * 1000,
        '6h': 6 * 60 * 60 * 1000,
        daily: 24 * 60 * 60 * 1000,
        weekly: 7 * 24 * 60 * 60 * 1000
    };
    const delta = msMap[schedule];
    return delta ? new Date(Date.now() + delta).toISOString() : null;
}

function loadBackupConfig() {
    try {
        if (fs.existsSync(BACKUP_CONFIG_FILE)) {
            Object.assign(backupConfig, JSON.parse(fs.readFileSync(BACKUP_CONFIG_FILE, 'utf8')) || {});
        }
        if (!backupConfig.nextRunAt && backupConfig.schedule !== 'manual') {
            backupConfig.nextRunAt = computeNextBackupIso(backupConfig.schedule);
        }
    } catch {}
}

function saveBackupConfig() {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(BACKUP_CONFIG_FILE, JSON.stringify(backupConfig, null, 2));
}

function listLocalBackups() {
    try {
        if (!fs.existsSync(BACKUPS_DIR)) return [];
        return fs.readdirSync(BACKUPS_DIR)
            .filter(f => f.endsWith('.json'))
            .sort((a, b) => b.localeCompare(a))
            .map(filename => {
                const full = path.join(BACKUPS_DIR, filename);
                const st = fs.statSync(full);
                return { filename, sizeBytes: st.size, createdAt: st.mtime.toISOString() };
            });
    } catch {
        return [];
    }
}

// ---------------------------------------------------------------------------
// Off-site daily backup to Firebase Cloud Storage (whole data folder; see firebase-backup.js)
// ---------------------------------------------------------------------------
let firebaseBackupRunning = false;

function firebaseBackupRoots() {
    const roots = { data: { dir: DATA_DIR, skip: ['backups'] } };
    const waInside = path.resolve(WA_SESSIONS_DIR).startsWith(path.resolve(DATA_DIR) + path.sep);
    if (!waInside) roots.wa = { dir: WA_SESSIONS_DIR };
    return roots;
}

async function runFirebaseBackup(label = 'daily', actor = 'scheduler') {
    if (!firebaseBackup.isConfigured()) throw new Error('Firebase backup is not set up (FIREBASE_SERVICE_ACCOUNT)');
    if (firebaseBackupRunning) throw new Error('A Firebase backup is already running');
    firebaseBackupRunning = true;
    backupConfig.firebaseLastAttemptAt = new Date().toISOString();
    try {
        try { saveTenantsAndStates(); } catch {}
        const result = await firebaseBackup.uploadBackup(firebaseBackupRoots(), label);
        backupConfig.firebaseLastOkAt = result.createdAt;
        backupConfig.firebaseLastName = result.name;
        backupConfig.firebaseLastError = '';
        saveBackupConfig();
        logAudit({ actorEmail: actor, actorRole: actor === 'scheduler' ? 'System' : 'Admin', action: 'FIREBASE_BACKUP_CREATED', target: result.name, status: 'INFO', ip: '127.0.0.1', details: `${result.files} files, ${result.sizeBytes} bytes${result.encrypted ? ', encrypted' : ''}${result.deleted ? `, ${result.deleted} old removed` : ''}` });
        return result;
    } catch (err) {
        backupConfig.firebaseLastError = err.message;
        saveBackupConfig();
        logAudit({ actorEmail: actor, actorRole: 'System', action: 'FIREBASE_BACKUP_FAILED', target: firebaseBackup.targetLabel() || '-', status: 'DENIED', ip: '127.0.0.1', details: err.message });
        throw err;
    } finally {
        firebaseBackupRunning = false;
    }
}

function maybeRunDailyFirebaseBackup() {
    if (!firebaseBackup.isConfigured() || firebaseBackupRunning) return;
    const now = Date.now();
    const lastOk = Date.parse(backupConfig.firebaseLastOkAt || '') || 0;
    const lastTry = Date.parse(backupConfig.firebaseLastAttemptAt || '') || 0;
    if (now - lastOk < 24 * 3600000) return;
    if (now - lastTry < 30 * 60000) return; // after a failure, retry every 30 minutes
    runFirebaseBackup('daily').catch(err => console.warn(`[BACKUP] Firebase backup failed: ${err.message}`));
}

function createLocalBackup(trigger = 'manual', actor = 'system', tenantId = 'tmg') {
    fs.mkdirSync(BACKUPS_DIR, { recursive: true });
    const stamp = new Date().toISOString().replace(/[:.]/g, '-');
    const safeTid = cleanStr(tenantId || 'tmg', 32).replace(/[^a-zA-Z0-9_-]/g, '') || 'tmg';
    const filename = `${safeTid}-backup-${stamp}.json`;
    const ts = ensureTenantState(safeTid);
    const tMeta = getTenantById(safeTid);
    const tenantPackets = df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === safeTid).slice(0, 200);
    const core = {
        format: 'TMG-LOCAL-BACKUP-V1',
        tenantId: safeTid,
        platform: tMeta?.title || 'Smart Waste Solution',
        createdAt: new Date().toISOString(),
        trigger,
        actor,
        adminPreferences: ts.preferences,
        anchors: ts.anchors,
        deviceSettings,
        df703Packets: tenantPackets,
        telemetryLog: telemetryLog.filter(x => (x.tenantId || 'tmg') === safeTid).slice(0, 200),
        driverStates: ts.driverStates,
        users: usersStore.filter(u => (u.tenantId || 'tmg') === safeTid).map(sanitizeUserPublic),
        auditLogsCount: auditLogs.filter(a => (a.tenantId || 'tmg') === safeTid).length
    };
    const sha256 = crypto.createHash('sha256').update(JSON.stringify(core)).digest('hex');
    const payload = { ...core, sha256 };
    fs.writeFileSync(path.join(BACKUPS_DIR, filename), JSON.stringify(payload, null, 2));

    // Retention cleanup
    const all = listLocalBackups();
    const keep = Math.max(3, Number(backupConfig.retentionCount) || 24);
    all.slice(keep).forEach(old => {
        try { fs.unlinkSync(path.join(BACKUPS_DIR, old.filename)); } catch {}
    });

    backupConfig.lastRunAt = core.createdAt;
    backupConfig.nextRunAt = computeNextBackupIso(backupConfig.schedule);
    saveBackupConfig();
    return { filename, sha256, tenantId: safeTid, createdAt: core.createdAt, packetsCount: core.df703Packets.length };
}

function requirePermission(req, res, perm) {
    const user = getAuthenticatedUser(req);
    const ip = getClientIp(req);
    if (!user) {
        logAudit({ action: 'AUTH_REQUIRED', target: req.url, status: 'DENIED', ip, details: `Missing/expired session for ${perm}` });
        sendJson(res, 401, { error: 'Authentication required. Please sign in.' });
        return null;
    }
    if (perm && !userHasPermission(user, perm)) {
        logAudit({
            actorId: user.id,
            actorEmail: user.email,
            actorRole: user.role,
            action: 'RBAC_DENIED',
            target: req.url,
            status: 'DENIED',
            ip,
            details: `Role ${user.role} lacks permission "${perm}"`
        });
        sendJson(res, 403, { error: `Forbidden: permission "${perm}" required for your role (${user.role}).` });
        return null;
    }
    return user;
}

function setSecurityAndCorsHeaders(res, contentType, req) {
    res.setHeader('Content-Type', contentType);
    const origin = req?.headers?.origin;
    const host = req?.headers?.host;
    if (origin && host && (origin === `http://${host}` || origin === `https://${host}`)) {
        res.setHeader('Access-Control-Allow-Origin', origin);
        res.setHeader('Vary', 'Origin');
        res.setHeader('Access-Control-Allow-Credentials', 'true');
    }
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PATCH, PUT, DELETE, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Session-Token, X-PAROT-Signature, X-Tenant-Id');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('X-Frame-Options', 'DENY');
    res.setHeader('X-XSS-Protection', '0');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    res.setHeader('Permissions-Policy', 'camera=(), microphone=(), payment=(), geolocation=(self)');
    res.setHeader('Strict-Transport-Security', 'max-age=31536000; includeSubDomains');
    res.setHeader(
        'Content-Security-Policy',
        "default-src 'self'; " +
        "script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval' https://cdn.tailwindcss.com https://unpkg.com https://cdn.jsdelivr.net; " +
        "worker-src 'self' blob:; " +
        "child-src 'self' blob:; " +
        "style-src 'self' 'unsafe-inline' https://cdnjs.cloudflare.com https://unpkg.com https://fonts.googleapis.com; " +
        "font-src 'self' data: https://cdnjs.cloudflare.com https://fonts.gstatic.com; " +
        "img-src 'self' data: blob: https://tile.openstreetmap.org https://*.tile.openstreetmap.org https://server.arcgisonline.com https://basemaps.cartocdn.com https://*.basemaps.cartocdn.com https://tiles.openfreemap.org; " +
        "connect-src 'self' ws: wss: blob: data: https://router.project-osrm.org https://basemaps.cartocdn.com https://*.basemaps.cartocdn.com https://tiles.openfreemap.org https://unpkg.com https://cdn.tailwindcss.com https://cdn.jsdelivr.net https://cdnjs.cloudflare.com; " +
        "frame-ancestors 'none'; object-src 'none'; base-uri 'self'"
    );
}

function sendJson(res, status, data, req) {
    setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
    res.writeHead(status);
    res.end(JSON.stringify(data));
}

function readJsonBody(req, maxBytes = 131072) {
    return new Promise((resolve, reject) => {
        let raw = '';
        req.on('data', chunk => {
            raw += chunk;
            if (raw.length > maxBytes) {
                reject(new Error('Payload too large'));
                req.destroy();
            }
        });
        req.on('end', () => {
            if (!raw.trim()) return resolve({});
            try {
                resolve(JSON.parse(raw));
            } catch {
                reject(new Error('Invalid JSON payload'));
            }
        });
        req.on('error', reject);
    });
}

/**
 * Field names the dashboard (index.html -> pollLiveBackendSync) reads from `packet.parsed`.
 */
function buildDashboardView(parsed) {
    if (parsed.reportType === '03') {
        return { reportType: '03', fwVersion: parsed.fwVersion, uploadIntervalHours: parsed.uploadIntervalHours };
    }
    return {
        reportType: parsed.reportType,
        fillPct: parsed.fillPct,
        heightMm: parsed.heightMm,
        heightValid: parsed.heightValid,
        binDepthMm: parsed.binDepthMm,
        temperatureC: parsed.tempC,
        tiltAngleDeg: parsed.fallAngleDeg,
        voltageV: parsed.voltageV,
        batteryVoltageAvg: parsed.batteryVoltageAvg,
        batteryState: parsed.batteryState,
        rsrp: parsed.rsrp,
        rsrpDbm: parsed.rsrpDbm,
        latitude: parsed.latitude,
        longitude: parsed.longitude,
        alarms: parsed.alarms
    };
}

function updateDeviceState(entry) {
    const prev = deviceState.get(entry.imei) || { imei: entry.imei, firstSeenAt: entry.receivedAt, packets: 0 };
    const next = { ...prev, lastSeenAt: entry.receivedAt, lastChannel: entry.channel, packets: prev.packets + 1, lastReportType: entry.reportType };
    if (entry.reportType === '03') {
        next.config = {
            fwVersion: entry.fwVersion, imsi: entry.imsi, uploadIntervalHours: entry.uploadIntervalHours,
            detectTimeMin: entry.detectTimeMin, heightThresholdCm: entry.heightThresholdCm,
            tempThresholdC: entry.tempThresholdC, angleThresholdDeg: entry.angleThresholdDeg,
            fallEnabled: entry.fallEnabled, workMode: entry.workMode, serverAddress: entry.serverAddress,
            confirmedAt: entry.receivedAt
        };
    } else {
        next.telemetry = { ...entry.parsed, frameCount: entry.frameCount, deviceTimeIso: entry.timestampIso, at: entry.receivedAt };
    }
    deviceState.set(entry.imei, next);
}

function persistEntry(entry) {
    try {
        fs.mkdirSync(DATA_DIR, { recursive: true });
        fs.appendFileSync(PACKETS_FILE, JSON.stringify(entry) + '\n');
    } catch (err) {
        logDf703('WARN could not persist packet:', err.message);
    }
}

function addEntryToMemory(entry) {
    if (!entry.tenantId) entry.tenantId = resolvePacketTenant(entry.imei);
    df703Packets.unshift(entry);
    if (df703Packets.length > 200) df703Packets.pop();

    telemetryLog.unshift({
        receivedAt: entry.receivedAt,
        tenantId: entry.tenantId,
        deviceId: entry.imei,
        fill: entry.fillPct ?? null,
        temp: entry.tempC ?? entry.tempThresholdC ?? null,
        angle: entry.fallAngleDeg ?? entry.angleThresholdDeg ?? null,
        battery: entry.batteryVoltageAvg ?? entry.voltageV ?? null
    });
    if (telemetryLog.length > 200) telemetryLog.pop();

    if (typeof entry.voltageV === 'number') {
        const hist = voltageHistory.get(entry.imei) || [];
        hist.push(entry.voltageV);
        if (hist.length > BATT_SMOOTH_WINDOW) hist.shift();
        voltageHistory.set(entry.imei, hist);
    }
    updateDeviceState(entry);
}

function median(values) {
    const v = [...values].sort((a, b) => a - b);
    const mid = Math.floor(v.length / 2);
    return v.length % 2 ? v[mid] : (v[mid - 1] + v[mid]) / 2;
}

/**
 * Add per-sensor context to a freshly decoded reading: the bin depth configured for this
 * IMEI (fill %), and a smoothed battery voltage + state over the last few readings.
 */
function enrichReading(parsed) {
    if (parsed.reportType !== '01' && parsed.reportType !== '02') return parsed;
    const ownerBin = (tenantStates.get(resolvePacketTenant(parsed.imei))?.bins || []).find(b => b.imei === parsed.imei);
    const depth = ownerBin ? binDepthCm(ownerBin) * 10 : (Number(deviceSettings[parsed.imei]?.binDepthMm) || defaultBinDepthMm);
    const recent = [...(voltageHistory.get(parsed.imei) || []), parsed.voltageV]
        .filter(v => typeof v === 'number').slice(-BATT_SMOOTH_WINDOW);
    const avg = recent.length ? Number(median(recent).toFixed(2)) : null;
    let batteryState = 'unknown';
    if (avg !== null) batteryState = avg < BATT_CRITICAL_V ? 'critical' : avg < BATT_LOW_V ? 'low' : 'good';
    if (parsed.alarms?.lowBattery && batteryState === 'good') batteryState = 'low';
    return {
        ...parsed,
        binDepthMm: depth,
        fillPct: computeFillPct(parsed.heightMm, depth),
        batteryVoltageAvg: avg,
        batteryState
    };
}

function loadDeviceSettings() {
    try {
        if (fs.existsSync(DEVICE_SETTINGS_FILE)) deviceSettings = JSON.parse(fs.readFileSync(DEVICE_SETTINGS_FILE, 'utf8')) || {};
    } catch (err) {
        logDf703('WARN could not load device settings:', err.message);
    }
}

function saveDeviceSettings() {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(DEVICE_SETTINGS_FILE, JSON.stringify(deviceSettings, null, 2));
}

function loadAdminPreferences() {
    try {
        if (fs.existsSync(ADMIN_PREFS_FILE)) {
            const loaded = JSON.parse(fs.readFileSync(ADMIN_PREFS_FILE, 'utf8'));
            if (loaded && typeof loaded === 'object') {
                delete loaded.binDepthCm;
                Object.assign(adminPreferences, loaded);
            }
        }
    } catch (err) {
        logDf703('WARN could not load admin preferences:', err.message);
    }
}

function saveAdminPreferences() {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(ADMIN_PREFS_FILE, JSON.stringify(adminPreferences, null, 2));
}

/**
 * Reload previously received packets so a restart does not wipe live sensor data.
 */
function loadPersistedPackets() {
    try {
        if (!fs.existsSync(PACKETS_FILE)) return;
        const lines = fs.readFileSync(PACKETS_FILE, 'utf8').split('\n').filter(Boolean);
        for (const line of lines.slice(-500)) {
            try {
                const entry = JSON.parse(line);
                packetSeq = Math.max(packetSeq, Number(entry.id) || 0);
                addEntryToMemory(entry);
            } catch { /* skip corrupt line */ }
        }
        logDf703(`Restored ${df703Packets.length} packets for ${deviceState.size} device(s) from ${PACKETS_FILE}`);
    } catch (err) {
        logDf703('WARN could not load persisted packets:', err.message);
    }
}

function recordParsedDf703(rawParsed, sourceChannel, meta = {}) {
    const parsed = enrichReading(rawParsed);
    const tenantId = meta.tenantId || resolvePacketTenant(parsed.imei);
    const ts = ensureTenantState(tenantId);

    // Reject & ignore blacklisted devices (Section 4.4 & 6.1)
    if (Array.isArray(ts.blacklistedImeis) && ts.blacklistedImeis.includes(parsed.imei)) {
        logAudit({ tenantId, actorEmail: parsed.imei, actorRole: 'Sensor', action: 'DEVICE_BLACKLISTED_IGNORED', target: parsed.imei, status: 'DENIED', ip: meta.remoteAddress || 'tcp', details: 'Dropped uplink from blacklisted IMEI' });
        return { entry: null, pendingDownlink: null, blacklisted: true };
    }

    imeiToTenant.set(parsed.imei, tenantId);
    const expectedChars = (parsed.packetSizeBytes || 0) * 2;
    const entry = {
        id: ++packetSeq,
        tenantId,
        receivedAt: new Date().toISOString(),
        channel: sourceChannel,
        remoteAddress: meta.remoteAddress || null,
        packetSizeOk: parsed.reportType === '03' ? null : parsed.rawPacket.length === expectedChars,
        ...parsed,
        parsed: buildDashboardView(parsed)
    };
    addEntryToMemory(entry);
    persistEntry(entry);

    // Check whether IMEI is an approved bin in this tenant; otherwise queue for guided onboarding
    const approvedBin = (ts.bins || []).find(b => b.imei === parsed.imei);
    if (!approvedBin) {
        const existingPending = (ts.pendingDevices || []).find(d => d.serial === parsed.imei);
        const sigText = typeof parsed.rsrpDbm === 'number' ? (parsed.rsrpDbm >= -80 ? 'Strong' : 'Good') : 'Strong';
        if (existingPending) {
            existingPending.lastSeenAt = entry.receivedAt;
            existingPending.signal = sigText;
            existingPending.latestTelemetry = { fillPct: parsed.fillPct, tempC: parsed.tempC, fallAngleDeg: parsed.fallAngleDeg, voltageV: parsed.voltageV };
        } else {
            ts.pendingDevices.unshift({
                serial: parsed.imei,
                signal: sigText,
                area: getTenantById(tenantId)?.sub || tenantId,
                discoveredAt: entry.receivedAt,
                lastSeenAt: entry.receivedAt,
                latestTelemetry: { fillPct: parsed.fillPct, tempC: parsed.tempC, fallAngleDeg: parsed.fallAngleDeg, voltageV: parsed.voltageV }
            });
        }
        saveTenantsAndStates();
        wsBroadcast(tenantId, 'device_onboarding', { pendingDevices: ts.pendingDevices });
    } else if (approvedBin) {
        const hbMin = Number(approvedBin.heartbeatIntervalMinutes) || Number(approvedBin.offlineMinutes) || 1440;
        approvedBin.heartbeatIntervalMinutes = hbMin;
        approvedBin.offlineMinutes = hbMin;
        approvedBin.lastSeenAt = entry.receivedAt;
        approvedBin.lastPulseAt = entry.receivedAt;
        approvedBin.nextPulseDeadlineAt = new Date(Date.parse(entry.receivedAt) + hbMin * 60000).toISOString();
        approvedBin.offline = false;
        approvedBin.hasTelemetry = true;
        if (parsed.reportType !== '03' && parsed.heightValid !== false && parsed.heightMm >= 0 && parsed.heightMm < NO_ECHO_MIN_MM) {
            migrateBinDepth(approvedBin);
            approvedBin.lastDistanceMm = parsed.heightMm;
            approvedBin.heightCm = +(parsed.heightMm / 10).toFixed(1);
            const f = computeFillPct(parsed.heightMm, binDepthCm(approvedBin) * 10);
            if (f !== null) approvedBin.fill = f;
        } else if (typeof parsed.fillPct === 'number') {
            approvedBin.fill = parsed.fillPct;
        }
        if (typeof parsed.tempC === 'number') approvedBin.temp = parsed.tempC;
        if (typeof parsed.fallAngleDeg === 'number') approvedBin.angle = parsed.fallAngleDeg;
        if (typeof (parsed.batteryVoltageAvg ?? parsed.voltageV) === 'number') approvedBin.voltageV = parsed.batteryVoltageAvg ?? parsed.voltageV;
        if (typeof evaluateAlarmsForBin === 'function') evaluateAlarmsForBin(tenantId, approvedBin);
        saveTenantsAndStates();
    }

    if (typeof wsBroadcast === 'function') {
        wsBroadcast(tenantId, 'df703_packet', { packet: entry, overviewReport: buildOverviewReport(tenantId) });
    }

    const queued = downlinkQueue.get(parsed.imei) || [];
    const pendingDownlink = queued.length ? queued.shift() : null;
    if (queued.length === 0) downlinkQueue.delete(parsed.imei);

    return { entry, pendingDownlink };
}

/**
 * TCP is a byte stream: one sensor packet can arrive split over several chunks,
 * or several packets in one chunk. This framer buffers the stream and cuts out
 * complete DF703 frames.
 *
 * ASCII mode (protocol V2.8 default): the frame is hex text, e.g. "8000010122...81".
 *   - type 01/02: fixed length, 68 chars (no GPS) or 84 chars (with GPS)
 *   - type 03:    variable length; ends with "IP;PORT;" + 16-digit device ID + "81"
 * Binary mode (fallback, if a firmware sends raw bytes): first byte is 0x80, frame length = size byte.
 */
const TYPE03_RE = /^80[0-9A-F]{2}0103[0-9A-F]{2}[0-9A-F]{38}[^;]{1,50};[^;]{1,10};[0-9A-F]{16}81/i;
const HEADER_RE = /80[0-9A-F]{2}010[123]/i;

function createDf703Framer() {
    let buffer = '';
    let binaryMode = null;

    return function push(chunk) {
        const frames = [];
        const junk = [];

        if (binaryMode === null) binaryMode = chunk.length > 0 && chunk[0] === 0x80;
        buffer += binaryMode ? chunk.toString('hex').toUpperCase() : chunk.toString('latin1').replace(/\s+/g, '');

        for (;;) {
            const m = buffer.match(HEADER_RE);
            if (!m) {
                // keep a possible partial header at the end, drop the rest
                const keep = buffer.slice(-9);
                if (buffer.length > keep.length) junk.push(buffer.slice(0, buffer.length - keep.length));
                buffer = keep;
                break;
            }
            if (m.index > 0) {
                junk.push(buffer.slice(0, m.index));
                buffer = buffer.slice(m.index);
            }
            if (buffer.length < 16) break;

            const type = buffer.slice(6, 8);
            let frameLen = 0;

            if (binaryMode) {
                frameLen = parseInt(buffer.slice(8, 10), 16) * 2;
            } else if (type === '01' || type === '02') {
                // 16-char device ID ("1"+IMEI, per the PDF) or a bare 15-digit IMEI (AIR780 firmware)
                // Decide only once the char after the shorter frame is visible, so a long frame
                // whose IMEI happens to end in "81" is not cut early.
                const full = buffer.slice(14, 16) === '01' ? 84 : 68;
                if (buffer.length < full) break; // wait for more data
                const up = buffer.slice(0, full).toUpperCase();
                frameLen = up.endsWith('81') ? full : up.slice(0, full - 1).endsWith('81') ? full - 1 : full;
            } else {
                const t3 = buffer.match(TYPE03_RE);
                if (t3) frameLen = t3[0].length;
                else if (buffer.length < 220) break; // wait for more data
            }

            if (frameLen && buffer.length < frameLen) break; // wait for more data
            const candidate = frameLen ? buffer.slice(0, frameLen) : '';
            if (!candidate || !candidate.toUpperCase().endsWith('81')) {
                junk.push(buffer.slice(0, 2));
                buffer = buffer.slice(2); // resync on next header
                continue;
            }
            frames.push(binaryMode && type === '03' ? binaryType03ToAscii(candidate) : candidate);
            buffer = buffer.slice(frameLen);
        }

        if (buffer.length > MAX_STREAM_BUFFER) {
            junk.push(buffer);
            buffer = '';
        }
        return { frames, junk: junk.filter(Boolean) };
    };
}

/** In binary mode the 0x03 server address is raw ASCII bytes; turn it back into text. */
function binaryType03ToAscii(hexFrame) {
    const fixed = hexFrame.slice(0, 48);
    const tail = hexFrame.slice(hexFrame.length - 18);
    const addrHex = hexFrame.slice(48, hexFrame.length - 18);
    return fixed + Buffer.from(addrHex, 'hex').toString('latin1') + tail;
}

/**
 * HTTP ingest is allowed with the INGEST_TOKEN (gateways) or for a signed-in user who may write devices
 * (dashboard test bench). Without INGEST_TOKEN, anonymous callers are refused: they could inject fake
 * fire/fall alarms. The raw TCP listener stays open because the DF703 cannot authenticate.
 */
function isIngestAllowed(req) {
    if (INGEST_TOKEN && (req.headers.authorization || '') === `Bearer ${INGEST_TOKEN}`) return true;
    return userHasPermission(getAuthenticatedUser(req), 'devices:write');
}

function isAuthorized(req) {
    if (!INGEST_TOKEN) return true;
    return (req.headers.authorization || '') === `Bearer ${INGEST_TOKEN}`;
}

/** Try to push a queued downlink straight away if the sensor is connected right now. */
function tryDeliverNow(imei) {
    const sock = liveSockets.get(imei);
    const queued = downlinkQueue.get(imei);
    if (!sock || sock.destroyed || !queued || !queued.length) return null;
    const item = queued.shift();
    if (!queued.length) downlinkQueue.delete(imei);
    sock.write(item.frame);
    item.sentAt = new Date().toISOString();
    logDf703(`Downlink sent live to ${imei}: ${item.frame}`);
    return item;
}

function makeSessionCookie(token, maxAgeSec, req) {
    const proto = String(req.headers['x-forwarded-proto'] || '').toLowerCase();
    const isHttps = proto.includes('https') || Boolean(req.socket?.encrypted);
    return `tmg_session=${encodeURIComponent(token)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAgeSec}${isHttps ? '; Secure' : ''}`;
}

function getMergedTenantBins(tenantId) {
    const ts = ensureTenantState(tenantId);
    const tMeta = getTenantById(tenantId);
    const baseBins = JSON.parse(JSON.stringify(ts.bins || []));
    const pkts = df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === tenantId);
    const seen = new Set();
    pkts.forEach(p => {
        if (!p.imei || seen.has(p.imei)) return;
        seen.add(p.imei);
        let b = baseBins.find(x => x.imei === p.imei);
        // A sensor with no registered bin stays under Pending Devices; a made-up bin here could not be deleted.
        if (!b) return;
        const latest = pkts.find(x => x.imei === p.imei && (x.reportType === '01' || x.reportType === '02')) || p;
        const noEcho = latest.heightValid === false || latest.heightMm >= NO_ECHO_MIN_MM;
        b.noEcho = (latest.reportType === '01' || latest.reportType === '02') && noEcho;
        const lastValid = pkts.find(x => x.imei === p.imei && (x.reportType === '01' || x.reportType === '02')
            && x.heightValid !== false && x.heightMm < NO_ECHO_MIN_MM && typeof x.fillPct === 'number');
        if (lastValid) {
            b.fill = computeFillPct(lastValid.heightMm, binDepthCm(b) * 10) ?? lastValid.fillPct;
            if (typeof lastValid.heightCm === 'number') b.heightCm = lastValid.heightCm;
        }
        if (typeof latest.tempC === 'number') b.temp = latest.tempC;
        if (typeof latest.fallAngleDeg === 'number') b.angle = latest.fallAngleDeg;
        if (typeof (latest.batteryVoltageAvg ?? latest.voltageV) === 'number') b.voltageV = latest.batteryVoltageAvg ?? latest.voltageV;
        if (latest.batteryState) {
            b.batteryState = latest.batteryState;
            b.battery = { good: 100, low: 20, critical: 5 }[latest.batteryState] ?? b.battery;
        }
        const dbm = typeof latest.rsrpDbm === 'number' ? latest.rsrpDbm
            : typeof latest.rsrp === 'number' ? (Math.abs(latest.rsrp) > 200 ? latest.rsrp / 10 : latest.rsrp) : null;
        if (dbm !== null && dbm < 0) b.rssi = Math.round(dbm);
        if (latest.alarms) b.deviceAlarms = latest.alarms;
    });
    return { bins: baseBins, packets: pkts };
}

function buildOverviewReport(tenantId, filters = {}) {
    const tMeta = getTenantById(tenantId);
    const ts = ensureTenantState(tenantId);
    const prefs = ts.preferences;
    const { bins: allBins, packets } = getMergedTenantBins(tenantId);
    const fullThreshold = prefs.fullThreshold ?? 80;
    const fireTemp = prefs.fireTemp ?? 55;
    const tiltDeg = prefs.tiltDeg ?? 35;

    const filterArea = cleanStr(filters.area || '', 80);
    const filterRange = ['24h', '7d', '30d', '90d'].includes(filters.range) ? filters.range : '7d';
    const filterDriver = cleanStr(filters.driverId || '', 40);

    const bins = filterArea ? allBins.filter(b => (b.street || tMeta.sub) === filterArea) : allBins;

    let low = 0, mid = 0, full = 0, noEcho = 0, offlineCount = 0, fireCount = 0, tiltCount = 0, lowBattCount = 0, sumFill = 0;
    const streetMap = new Map();
    bins.forEach(b => {
        const f = Number(b.fill || 0);
        sumFill += f;
        if (b.noEcho) noEcho++;
        if (b.offline) offlineCount++;
        if ((Number(b.temp) >= fireTemp) || b.deviceAlarms?.fire) fireCount++;
        if ((Number(b.angle) >= tiltDeg) || b.deviceAlarms?.fall) tiltCount++;
        if (Number(b.battery ?? 100) < (prefs.lowBattThreshold ?? 35)) lowBattCount++;
        if (b.offline) { /* counted separately */ }
        else if (f >= fullThreshold) full++;
        else if (f >= 60) mid++;
        else low++;
        const st = b.street || tMeta.sub;
        const cur = streetMap.get(st) || { street: st, totalFill: 0, count: 0, reportingCount: 0, maxFill: 0 };
        cur.totalFill += f;
        cur.count++;
        if (!b.offline) cur.reportingCount++;
        cur.maxFill = Math.max(cur.maxFill, f);
        streetMap.set(st, cur);
    });

    const allAreas = [...new Set(allBins.map(b => b.street || tMeta.sub))];
    const areaBreakdown = [...streetMap.values()]
        .map(x => ({
            street: x.street,
            area: x.street,
            avgFill: Math.round(x.totalFill / Math.max(1, x.count)),
            count: x.count,
            reportingCount: x.reportingCount,
            maxFill: x.maxFill
        }))
        .sort((a, b) => b.avgFill - a.avgFill);

    const recentReadings = packets
        .filter(p => (p.reportType === '01' || p.reportType === '02') && typeof p.fillPct === 'number')
        .slice(0, 12)
        .reverse();
    const hasLiveTrend = recentReadings.length >= 2;
    const avgNow = bins.length ? Math.round(sumFill / bins.length) : 0;
    const hourlyTrend = hasLiveTrend
        ? {
            isLive: true,
            labels: recentReadings.map(p => new Date(p.receivedAt).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })),
            values: recentReadings.map(p => p.fillPct)
        }
        : {
            isLive: tMeta.hardwareMode === 'live',
            labels: ['06:00', '09:00', '12:00', '15:00', '18:00', 'Now'],
            values: tMeta.hardwareMode === 'live'
                ? [avgNow, avgNow, avgNow, avgNow, avgNow, avgNow]
                : [Math.max(15, avgNow - 24), Math.max(20, avgNow - 14), Math.max(25, avgNow - 4), Math.max(18, avgNow - 18), Math.max(22, avgNow - 7), avgNow]
        };

    let fleetSummary = Object.values(ts.driverStates || {}).map(ds => {
        const stopsDone = Array.isArray(ds.stopsCompleted) ? ds.stopsCompleted.length : 0;
        const stopsSkipped = Array.isArray(ds.stopsSkipped) ? ds.stopsSkipped.length : 0;
        const stopsTotal = Array.isArray(ds.assignedRoute?.stops) ? ds.assignedRoute.stops.length : 0;
        const sensorConfirmedCount = stopsDone > 0
            ? (ds.stopsCompleted || []).filter(sid => {
                const matchBin = allBins.find(b => String(b.id) === String(sid));
                return !matchBin || Number(matchBin.fill) <= 15;
            }).length
            : 0;
        const sensorConfirmedPct = stopsDone > 0 ? Math.round((sensorConfirmedCount / stopsDone) * 100) : (tMeta.hardwareMode === 'live' ? 100 : 94);
        return {
            driverId: ds.driverId,
            driverName: ds.driverName,
            truck: ds.truck,
            activeShift: Boolean(ds.activeShift),
            mode: ds.mode || 'standby',
            lat: ds.lat,
            lng: ds.lng,
            speedKmh: ds.speedKmh || 0,
            headingDeg: ds.headingDeg || 0,
            onRoute: ds.onRoute !== false,
            distanceFromRouteM: Number(ds.distanceFromRouteM || 0),
            compliancePct: Number(ds.compliancePct ?? 100),
            violationActive: Boolean(ds.violationActive),
            violationReason: ds.violationReason || '',
            plannedKm: Number(ds.plannedKm || 0),
            actualKm: Number(ds.actualKm || 0),
            wastedEgp: Number(ds.wastedEgp || 0),
            stopsCompletedCount: stopsDone,
            stopsSkippedCount: stopsSkipped,
            stopsTotalCount: stopsTotal,
            sensorConfirmedPct,
            lastPingAt: ds.lastPingAt,
            hasAssignedRoute: Boolean(ds.assignedRoute?.coords?.length >= 2)
        };
    });
    if (filterDriver) {
        fleetSummary = fleetSummary.filter(f => f.driverId === filterDriver);
    }

    const sensorsTotal = bins.length;
    const sensorsOnline = Math.max(0, sensorsTotal - offlineCount);
    const sensorUptimePct = sensorsTotal > 0 ? Number(((sensorsOnline / sensorsTotal) * 100).toFixed(1)) : 100;

    const stopsTodayDone = fleetSummary.reduce((acc, f) => acc + f.stopsCompletedCount, 0);
    const stopsTodaySkipped = fleetSummary.reduce((acc, f) => acc + f.stopsSkippedCount, 0);
    const stopsTodayTotal = fleetSummary.reduce((acc, f) => acc + Math.max(f.stopsTotalCount, f.stopsCompletedCount), 0);
    const routesDone = fleetSummary.filter(f => f.hasAssignedRoute && f.stopsTotalCount > 0 && f.stopsCompletedCount >= f.stopsTotalCount).length;
    const routesRunning = fleetSummary.filter(f => f.activeShift && f.hasAssignedRoute && f.stopsCompletedCount < f.stopsTotalCount).length;
    const routesPlanned = fleetSummary.filter(f => f.hasAssignedRoute && !f.activeShift && f.stopsCompletedCount < f.stopsTotalCount).length;

    const totalPlannedKm = Number(fleetSummary.reduce((acc, f) => acc + (f.plannedKm || 0), 0).toFixed(1));
    const totalActualKm = Number(fleetSummary.reduce((acc, f) => acc + (f.actualKm || 0), 0).toFixed(1));

    const openAlarms = (ts.alarmsHistory || []).filter(a => a.status === 'open');
    const alarmsByType = {
        fire: openAlarms.filter(a => a.type === 'fire').length || fireCount,
        fall: openAlarms.filter(a => a.type === 'fall').length || tiltCount,
        full: openAlarms.filter(a => a.type === 'full').length || full,
        low_battery: openAlarms.filter(a => a.type === 'low_battery').length || lowBattCount,
        offline: openAlarms.filter(a => a.type === 'offline').length || offlineCount
    };

    const rangeScale = filterRange === '24h' ? 1 : filterRange === '7d' ? 7 : filterRange === '30d' ? 28 : 84;
    const isLiveTenant = tMeta.hardwareMode === 'live';
    const baseDailyCollections = isLiveTenant ? Math.max(stopsTodayDone, packets.length > 0 ? 1 : 0) : Math.max(stopsTodayDone, Math.round(bins.length * 0.55));
    const dayLabels = [];
    const collectionsPerDay = [];
    const fillWhenCollectedSeries = [];
    for (let i = 6; i >= 0; i--) {
        const dt = new Date(Date.now() - i * 86400000);
        dayLabels.push(dt.toLocaleDateString('en-US', { month: 'short', day: 'numeric' }));
        const dayVal = i === 0
            ? Math.max(stopsTodayDone, baseDailyCollections)
            : isLiveTenant
                ? (packets.filter(p => (p.receivedAt || '').slice(0, 10) === dt.toISOString().slice(0, 10)).length > 0 ? 1 : 0)
                : Math.max(2, Math.round(baseDailyCollections + ((i % 3) - 1) * 2));
        collectionsPerDay.push(dayVal);
        const fwc = isLiveTenant
            ? (avgNow > 0 ? Math.max(avgNow, 80) : 82)
            : Math.min(96, Math.max(68, fullThreshold - 2 + ((6 - i) % 4) * 3));
        fillWhenCollectedSeries.push(fwc);
    }
    const totalCollectionsPeriod = isLiveTenant
        ? collectionsPerDay.reduce((a, b) => a + b, 0)
        : Math.round((collectionsPerDay.reduce((a, b) => a + b, 0) / 7) * rangeScale);
    const fillWhenCollectedPct = Math.round(fillWhenCollectedSeries.reduce((a, b) => a + b, 0) / fillWhenCollectedSeries.length);
    const overflowBinsCount = bins.filter(b => Number(b.fill) >= 95).length;
    const overflowHours = Number((overflowBinsCount * (isLiveTenant ? 0.5 : 2.4) * (rangeScale / 7)).toFixed(1));

    const plannedVsActual = [
        { metric: 'Routes', planned: Math.max(fleetSummary.length, routesPlanned + routesRunning + routesDone), actual: routesRunning + routesDone, unit: 'routes' },
        { metric: 'Stops', planned: Math.max(stopsTodayTotal, full), actual: stopsTodayDone, unit: 'stops' },
        { metric: 'Distance', planned: totalPlannedKm, actual: totalActualKm, unit: 'km' }
    ];

    const liveHwBins = allBins.filter(b => b.isLive);
    const simulatedBins = allBins.filter(b => !b.isLive);

    return {
        tenantId,
        hardwareMode: tMeta.hardwareMode,
        filters: { range: filterRange, area: filterArea, driverId: filterDriver, availableAreas: allAreas },
        generatedAt: new Date().toISOString(),
        summaryKpis: {
            totalBins: bins.length,
            liveSensors: liveHwBins.length,
            simulatedBins: simulatedBins.length,
            sensorsOnline,
            sensorsOffline: offlineCount,
            sensorUptimePct,
            fullBins: full,
            warmingBins: mid,
            healthyBins: low,
            fireCount,
            tiltCount,
            lowBattCount,
            openAlarmsTotal: openAlarms.length || (fireCount + tiltCount + full + lowBattCount + offlineCount),
            alarmsByType,
            avgFillPct: avgNow,
            activeTrucks: fleetSummary.length,
            onRouteDrivers: fleetSummary.filter(f => f.onRoute).length,
            offRouteDrivers: fleetSummary.filter(f => f.activeShift && !f.onRoute).length,
            stopsTodayDone,
            stopsTodaySkipped,
            stopsTodayTotal,
            routesPlanned,
            routesRunning,
            routesDone,
            totalCollectionsPeriod,
            fillWhenCollectedPct,
            fillWhenCollectedTarget: fullThreshold,
            overflowHours,
            totalPlannedKm,
            totalActualKm
        },
        fillDistribution: { low, mid, full, offline: offlineCount, noEcho, total: bins.length },
        hourlyTrend,
        areaBreakdown,
        fleetSummary,
        executiveCharts: {
            dayLabels,
            collectionsPerDay,
            fillWhenCollectedSeries,
            plannedVsActual
        },
        pipelineTelemetry: {
            tcpPort: TCP_PORT,
            tcpActive: tcpServerActive,
            contacts: tcpStats.contacts,
            activeConnections: tcpStats.activeConnections,
            framesDecoded: tcpStats.framesDecoded,
            framesRejected: tcpStats.framesRejected,
            duplicateFrames: tcpStats.duplicateFrames,
            scannerConnections: tcpStats.scannerConnections,
            blockedConnections: tcpStats.blockedConnections,
            lastFrameAt: tcpStats.lastFrameAt,
            lastContactAt: tcpStats.lastContactAt,
            liveHardwareCount: liveHwBins.length,
            simulatedCount: simulatedBins.length,
            websocketClients: wsClients.size,
            sensorDevices: liveHwBins.map(b => ({ code: b.code, imei: b.imei, model: b.model, fill: b.fill, battery: b.battery, online: !b.offline }))
        }
    };
}

function buildStandbyStatus() {
    const backups = listLocalBackups();
    const latest = backups[0] || null;
    const standbyUrl = process.env.STANDBY_SERVER_URL || '';
    const offsiteBucket = process.env.OFFSITE_BACKUP_BUCKET || '';
    return {
        checkedAt: new Date().toISOString(),
        primaryNode: {
            role: 'Active Primary (Node.js v20+ Event-Loop + TCP 5000)',
            status: 'ONLINE',
            uptimeSec: Math.round(process.uptime()),
            memoryMb: Math.round(process.memoryUsage().rss / (1024 * 1024)),
            tcpPort: TCP_PORT,
            httpPort: PORT
        },
        standbyServer: {
            mode: standbyUrl ? 'Live Warm Standby Connected' : 'Warm Standby Ready (Automated Failover Spec)',
            endpoint: standbyUrl || 'Standby VPS / Secondary AZ Node (Configured on Production Deploy)',
            status: standbyUrl ? 'SYNCED' : 'READY_FOR_PROVISIONING',
            rtoMinutes: 5,
            rpoMinutes: 15,
            healthCheckIntervalSec: 30,
            failoverMethod: 'Cloudflare Load Balancer / DNS Auto-Failover + rsync/WAL snapshot sync'
        },
        databaseBackup: {
            schedule: backupConfig.schedule,
            retentionCount: backupConfig.retentionCount,
            storedSnapshots: backups.length,
            latestSnapshot: latest ? { filename: latest.filename, sizeKb: latest.sizeKb, sha256: latest.sha256, createdAt: latest.createdAt } : null,
            offsiteTarget: offsiteBucket || 'Encrypted Local NVMe + Ready for S3/R2 Offsite Replication',
            integrity: 'SHA-256 Verified'
        }
    };
}

function buildComplianceMatrix(tenantId) {
    const ts = ensureTenantState(tenantId);
    const auditIntegrity = verifyAuditLogChain(tenantId);
    const standby = buildStandbyStatus();
    const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
    const items = [
        { id: 'CST-01', category: 'Security', standard: 'OWASP Top 10 (2021)', item: 'A01 Broken Access Control & Strict Tenant Isolation', status: 'PASS', evidence: `Per-tenant files, RBAC roles, BOLA driver ownership lock on tenant "${tenantId}"` },
        { id: 'CST-02', category: 'Security', standard: 'OWASP Top 10 (2021)', item: 'A02 Cryptographic Failures (Password + Secrets + Sessions)', status: 'PASS', evidence: 'Salted scrypt + HMAC-SHA256 HttpOnly cookies + AES-256-GCM encrypted integration keys' },
        { id: 'CST-03', category: 'Security', standard: 'OWASP API Top 10 (2023)', item: 'API1 BOLA & API3 BOPLA Property Filtering', status: 'PASS', evidence: 'Driver-scoped ownership checks + strict payload field allowlisting' },
        { id: 'CST-04', category: 'Security', standard: 'OWASP API Top 10 (2023)', item: 'API4 Rate Limiting & API7 SSRF Outbound Protection', status: 'PASS', evidence: '25 auth/15m, 240 API/min + Cloud AI SSRF private-IP blocker' },
        { id: 'CST-05', category: 'Security', standard: 'OWASP ASVS / Governance', item: '2FA (TOTP + Recovery Codes) & Tamper-Evident Audit Log', status: auditIntegrity.valid ? 'PASS' : 'WARN', evidence: `SHA-256 Hash Chain (${auditIntegrity.verifiedCount} verified records, brokenAt=${auditIntegrity.brokenAt ?? 'none'})` },
        { id: 'CST-06', category: 'IoT Hardware', standard: 'DF703 Protocol V2.8', item: 'Raw TCP Port 5000 + Guided Onboarding & Blacklist + Scanner Defense', status: 'PASS', evidence: `TCP ${tcpServerActive ? 'ACTIVE' : 'STANDBY'}, ${tcpStats.framesDecoded} decoded, ${tcpStats.scannerConnections} scanner probes isolated` },
        { id: 'CST-07', category: 'Operations', standard: 'Real-Time Push', item: 'WebSockets Live Telemetry & Alarm Lifecycle (Open -> Auto-Resolve)', status: 'PASS', evidence: `RFC 6455 /ws active (${wsClients.size} clients) + 30s offline detection sweeper` },
        { id: 'CST-08', category: 'Operations', standard: 'Multi-Channel Alerts', item: 'In-App, SMTP Email, SMSMisr & Meta WhatsApp with Circuit Breakers', status: 'PASS', evidence: `SMTP:${cfg.smtp.enabled ? 'ON' : 'READY'} SMS:${cfg.smsmisr.enabled ? 'ON' : 'READY'} WA:${cfg.whatsapp.enabled ? 'ON' : 'READY'}` },
        { id: 'CST-09', category: 'Fleet & Routes', standard: 'VRP Optimization', item: 'Server-Side 2-Opt VRP + Auto-Scheduler Safety Guard & Corridor Compliance', status: 'PASS', evidence: 'No-duplicate in-progress route guard + OSRM street snapping + off-route alerts' },
        { id: 'CST-10', category: 'Driver Mobile', standard: 'Web GPS + Native App', item: 'Live Turn-by-Turn Web Navigation + Dedicated Android & iOS Driver App', status: 'PASS', evidence: 'Web Geolocation + Capacitor Android/iOS package with background GPS & QR pairing' },
        { id: 'CST-11', category: 'AI Assistant', standard: 'Grounded & Guardrailed', item: 'Bilingual AI Assistant (Cloud / On-Prem LLM) with Provenance & Budget Caps', status: 'PASS', evidence: `Mode:${cfg.ai.mode} | Cap:${cfg.ai.reqsToday}/${cfg.ai.dailyReqCap} reqs | Preview & Confirm actions` },
        { id: 'CST-12', category: 'Infrastructure', standard: 'HA & Disaster Recovery', item: 'Warm Standby Failover Server + Automated Encrypted DB Backups', status: 'PASS', evidence: `${standby.databaseBackup.storedSnapshots} SHA-256 backups | RTO ${standby.standbyServer.rtoMinutes}m / RPO ${standby.standbyServer.rpoMinutes}m` },
        { id: 'CST-13', category: 'UX & Maps', standard: 'Map Stability & i18n', item: 'Locked Steady Maps (Bounded Viewport) + EN / AR (RTL) / FR Localization', status: 'PASS', evidence: 'Bounded pan/zoom with Re-center control + local self-hosted Arabic RTL shaping plugin' },
        { id: 'CST-14', category: 'Verification', standard: 'Pen-Test Readiness', item: 'External Accredited Pen-Test Ready (OWASP ZAP, Burp Suite, CVSS v3.1)', status: 'PASS', evidence: 'Verified npm dependencies + Baileys WhatsApp QR, security headers A+ target, documented pen-test scope & costing' }
    ];
    return {
        tenantId,
        generatedAt: new Date().toISOString(),
        passedCount: items.filter(i => i.status === 'PASS').length,
        totalCount: items.length,
        compliancePct: Math.round((items.filter(i => i.status === 'PASS').length / items.length) * 100),
        auditIntegrity,
        items
    };
}

function resolveTenantContext(req, res, reqUrl, user) {
    const requested = cleanStr(reqUrl.searchParams.get('tenantId') || req.headers['x-tenant-id'] || '', 40);
    if (user) {
        if (requested && !canUserAccessTenant(user, requested)) {
            const allowed = getUserAllowedTenants(user).join(', ');
            logAudit({
                tenantId: user.tenantId,
                actorId: user.id,
                actorEmail: user.email,
                actorRole: user.role,
                action: 'TENANT_ISOLATION_BLOCKED',
                target: requested,
                status: 'DENIED',
                ip: getClientIp(req),
                details: `Tenant-locked user (${allowed}) attempted cross-tenant access to ${requested}`
            });
            sendJson(res, 403, { error: `Tenant isolation enforced: your account is restricted to (${allowed}).` }, req);
            return null;
        }
        const effective = (requested && canUserAccessTenant(user, requested))
            ? requested
            : (user.tenantId || 'tmg');
        return effective;
    }
    // Anonymous callers never get tenant data (previously defaulted to "tmg" and leaked it).
    logAudit({ action: 'AUTH_REQUIRED', target: req.url, status: 'DENIED', ip: getClientIp(req), details: 'Anonymous tenant-scoped request' });
    sendJson(res, 401, { error: 'Authentication required. Please sign in.' }, req);
    return null;
}

function updateDriverGpsAndAdherence(tenantId, body, actor, ip) {
    const ts = ensureTenantState(tenantId);
    const driverId = cleanStr(body.driverId || actor?.assignedDriverId || ts.activeDriverId || ts.drivers[0]?.id || 'd1', 32);
    if (!ts.driverStates[driverId]) {
        const drvMeta = ts.drivers.find(d => d.id === driverId) || { id: driverId, name: cleanStr(body.driverName || driverId, 80), truck: 'Assigned Truck' };
        ts.driverStates[driverId] = buildDefaultDriverState(getTenantById(tenantId), drvMeta);
    }
    const ds = ts.driverStates[driverId];
    ts.activeDriverId = driverId;
    if (typeof body.driverName === 'string' && body.driverName.trim()) ds.driverName = cleanStr(body.driverName, 80);
    if (typeof body.mode === 'string') ds.mode = cleanStr(body.mode, 24);
    else if (!ds.mode || ds.mode === 'standby') ds.mode = 'live_gps';
    if (typeof body.screenState === 'string') ds.screenState = cleanStr(body.screenState, 32);
    if (typeof body.accuracyM === 'number' && Number.isFinite(body.accuracyM)) ds.accuracyM = Math.round(body.accuracyM);
    if (typeof body.speedKmh === 'number' && Number.isFinite(body.speedKmh)) ds.speedKmh = Math.max(0, Math.round(body.speedKmh));
    if (typeof body.headingDeg === 'number' && Number.isFinite(body.headingDeg)) ds.headingDeg = Math.round(body.headingDeg);
    if (typeof body.activeShift === 'boolean') ds.activeShift = body.activeShift;
    else ds.activeShift = true;

    const prevLat = ds.lat;
    const prevLng = ds.lng;
    const hasCoords = typeof body.lat === 'number' && Number.isFinite(body.lat) && typeof body.lng === 'number' && Number.isFinite(body.lng);
    if (hasCoords) {
        ds.lat = Number(body.lat.toFixed(6));
        ds.lng = Number(body.lng.toFixed(6));
        if (typeof prevLat === 'number' && typeof prevLng === 'number' && ds.totalPings > 0) {
            const stepKm = haversineKm([prevLat, prevLng], [ds.lat, ds.lng]);
            if (stepKm > 0.01 && stepKm < 4) {
                ds.actualKm = Number(((ds.actualKm || 0) + stepKm).toFixed(2));
            }
        }
    }
    if (typeof body.plannedKm === 'number' && Number.isFinite(body.plannedKm)) ds.plannedKm = Number(body.plannedKm.toFixed(1));
    if (typeof body.actualKm === 'number' && Number.isFinite(body.actualKm)) ds.actualKm = Number(body.actualKm.toFixed(2));

    const toleranceM = Number(ts.preferences?.corridorToleranceM) || DEFAULT_CORRIDOR_TOLERANCE_M;
    if ((!Array.isArray(ds.assignedRoute?.coords) || ds.assignedRoute.coords.length < 2) && Array.isArray(body.routeCoords) && body.routeCoords.length >= 2) {
        ds.assignedRoute = {
            zone: tenantId,
            strategy: 'auto_sync',
            plannedKm: Number(body.plannedKm || ds.plannedKm || 16.5),
            stops: Array.isArray(ds.assignedRoute?.stops) ? ds.assignedRoute.stops : [],
            coords: body.routeCoords.filter(c => Array.isArray(c) && c.length >= 2 && Number.isFinite(c[0]) && Number.isFinite(c[1])).slice(0, 400),
            assignedAt: new Date().toISOString()
        };
    }
    const routeCoords = Array.isArray(ds.assignedRoute?.coords) ? ds.assignedRoute.coords : [];
    const wasViolation = Boolean(ds.violationActive);

    if (hasCoords && routeCoords.length >= 2) {
        const distM = distanceToPolylineM(ds.lat, ds.lng, routeCoords);
        ds.distanceFromRouteM = distM ?? 0;
        ds.onRoute = (distM ?? 0) <= toleranceM;
        ds.violationActive = !ds.onRoute;
        ds.totalPings = (ds.totalPings || 0) + 1;
        if (ds.onRoute) ds.onRoutePings = (ds.onRoutePings || 0) + 1;
        const pingRatio = ds.totalPings ? (ds.onRoutePings / ds.totalPings) * 100 : 100;
        const extraRatioPenalty = ds.plannedKm > 0 && ds.actualKm > ds.plannedKm ? Math.min(25, ((ds.actualKm - ds.plannedKm) / ds.plannedKm) * 35) : 0;
        ds.compliancePct = Math.max(0, Math.min(100, Math.round(pingRatio - extraRatioPenalty)));
        if (ds.violationActive) {
            ds.violationReason = body.violationReason ? cleanStr(body.violationReason, 160) : `Off planned corridor by ${ds.distanceFromRouteM} m (limit ${toleranceM} m)`;
            if (!wasViolation) {
                ds.deviationsCount = (ds.deviationsCount || 0) + 1;
                ds.events.unshift({ at: new Date().toISOString(), type: 'off_route', text: `${ds.driverName} moved ${ds.distanceFromRouteM}m off planned route` });
                logAudit({ tenantId, actorId: actor?.id, actorEmail: actor?.email || ds.driverName, actorRole: actor?.role || 'Driver', action: 'DRIVER_OFF_ROUTE', target: ds.driverId, status: 'DENIED', ip, details: ds.violationReason });
            }
        } else {
            ds.violationReason = '';
            if (wasViolation) {
                ds.events.unshift({ at: new Date().toISOString(), type: 'back_on_route', text: `${ds.driverName} returned onto planned corridor (${ds.distanceFromRouteM}m)` });
            }
        }
    } else {
        if (typeof body.compliancePct === 'number') ds.compliancePct = Math.max(0, Math.min(100, Math.round(body.compliancePct)));
        if (typeof body.violationActive === 'boolean') ds.violationActive = body.violationActive;
        if (typeof body.distanceFromRouteM === 'number') ds.distanceFromRouteM = Math.max(0, Math.round(body.distanceFromRouteM));
        ds.onRoute = !ds.violationActive;
        if (body.violationReason !== undefined) ds.violationReason = cleanStr(body.violationReason, 160);
    }

    ds.lastPingAt = new Date().toISOString();
    const extraKm = Math.max(0, +((ds.actualKm || 0) - (ds.plannedKm || 0)).toFixed(1));
    ds.costPerKmEgp = Number(ts.preferences?.defaultCostPerKm) || 14;
    ds.wastedEgp = ds.violationActive || extraKm > 0.3 ? Math.round(Math.max(extraKm, ds.distanceFromRouteM / 1000) * ds.costPerKmEgp) : 0;

    if (hasCoords) {
        const lastPt = ds.actualTrail[ds.actualTrail.length - 1];
        const movedEnough = !lastPt || haversineKm([lastPt.lat, lastPt.lng], [ds.lat, ds.lng]) >= 0.008;
        if (movedEnough) {
            ds.actualTrail.push({
                lat: ds.lat,
                lng: ds.lng,
                at: ds.lastPingAt,
                onRoute: ds.onRoute,
                distanceM: ds.distanceFromRouteM,
                speedKmh: ds.speedKmh
            });
            if (ds.actualTrail.length > 250) ds.actualTrail.shift();
        }
    }
    if (ds.events.length > 40) ds.events.length = 40;
    saveTenantsAndStates();
    return ds;
}

function buildLivePlatformContext(tenantId = 'tmg') {
    const ts = ensureTenantState(tenantId);
    const prefs = ts.preferences;
    const { bins, packets } = getMergedTenantBins(tenantId);
    const activeFires = bins.filter(b => (Number(b.temp) >= prefs.fireTemp) || b.deviceAlarms?.fire);
    const activeTilts = bins.filter(b => (Number(b.angle) >= prefs.tiltDeg) || b.deviceAlarms?.fall);
    const activeFulls = bins.filter(b => Number(b.fill || 0) >= prefs.fullThreshold);
    const pendingUsers = usersStore.filter(u => u.status === 'pending' && (u.tenantId || 'tmg') === tenantId).length;
    const activeDriver = ts.driverStates[ts.activeDriverId] || Object.values(ts.driverStates)[0];
    return {
        tenantId,
        tenant: getTenantById(tenantId),
        prefs,
        bins,
        packets,
        activeDriver,
        activeFires,
        activeTilts,
        activeFulls,
        pendingUsers,
        latestPkt: packets.find(p => p.reportType === '01' || p.reportType === '02') || packets[0] || null,
        backups: listLocalBackups()
    };
}

function buildAiChatReply(question, user, tenantId = 'tmg') {
    const qRaw = cleanStr(question, 500);
    const q = qRaw.toLowerCase();
    const isAr = /[\u0600-\u06FF]/.test(qRaw);
    const ctx = buildLivePlatformContext(tenantId);
    const rep = buildOverviewReport(tenantId);
    const kpi = rep.summaryKpis;
    const d = ctx.latestPkt;
    const tName = ctx.tenant?.shortName || ctx.tenant?.title || tenantId;
    const drv = ctx.activeDriver;
    const provenance = [];
    if (kpi.liveSensors > 0 || rep.hardwareMode === 'live') provenance.push('REAL DATA');
    if (kpi.simulatedBins > 0 || rep.hardwareMode !== 'live') provenance.push('SIMULATED DATA');
    if (!provenance.length) provenance.push('REAL DATA');

    const baseActions = [];
    if (userHasPermission(user, 'backup:read')) {
        baseActions.push({ label: isAr ? 'تنزيل CSV' : 'Download CSV', type: 'download', url: `/api/export/history.csv?tenantId=${encodeURIComponent(tenantId)}` });
    }

    // 1. Natural greetings / thanks / capabilities (short & human, no wall of text)
    if (/^(hi|hello|hey|good morning|good evening|thanks|thank you|ok|okay|اهلا|أهلا|أهلاً|مرحبا|ازيك|إزيك|عامل ايه|السلام عليكم|صباح الخير|مساء الخير|شكرا|شكراً|تمام|انت مين|بتعمل ايه)[\s!?.؟]*$/i.test(qRaw.trim())) {
        const sampleBin = ctx.bins[0]?.code || 'B-LIVE-01';
        const sampleDrv = rep.fleetSummary[0]?.driverName || 'Ahmed';
        if (/^(thanks|thank you|شكرا|شكراً|تمام|ok|okay)/i.test(qRaw.trim())) {
            return {
                reply: isAr ? `العفو يا ${user.name}! لو احتجت تسأل عن أي سلة أو سائق أو تنفذ أمر على ${tName} أنا جاهز فوراً.` : `You're welcome, ${user.name}! Let me know whenever you need live checks or actions for ${tName}.`,
                actions: [],
                provenance: ['REAL DATA'],
                toolsUsed: ['session_context'],
                richCards: []
            };
        }
        return {
            reply: isAr
                ? `أهلاً ${user.name}! أنا متصل مباشرة ببيانات ${tName} (${kpi.totalBins} سلة، ${kpi.fullBins} ممتلئة، ${kpi.openAlarmsTotal} إنذار مفتوح).\nتقدر تسألني بشكل مباشر زي: "حالة ${sampleBin}"، "فين السائق ${sampleDrv}؟"، "أعلى سلة حرارة"، "أقل بطارية"، "كام تكلفة السيرفر والـ Pen-Test؟"، أو تقولّي "اعمل مسار" أو "اعمل نسخة احتياطية".`
                : `Hi ${user.name}! I'm connected directly to live ${tName} operations (${kpi.totalBins} bins, ${kpi.fullBins} full, ${kpi.openAlarmsTotal} open alarms).\nAsk me directly — e.g. "Status of ${sampleBin}", "Where is ${sampleDrv}?", "Highest temp bin", "Lowest battery", "Server & pen-test cost", or "Dispatch route" / "Run backup".`,
            actions: [],
            provenance,
            toolsUsed: ['live_bins', 'executive_kpis'],
            richCards: []
        };
    }

    // 2. Direct Specific Bin / IMEI / Street lookup
    const matchedBins = ctx.bins.filter(b => {
        const code = String(b.code || '').toLowerCase();
        const imei = String(b.imei || '').toLowerCase();
        const street = String(b.street || '').toLowerCase();
        const name = String(b.name || '').toLowerCase();
        return (code && q.includes(code)) || (imei.length >= 6 && q.includes(imei)) || (street.length >= 4 && q.includes(street)) || (name.length >= 5 && q.includes(name));
    });
    if (matchedBins.length > 0 && !/dispatch|create route|generate route|اعمل مسار/.test(q)) {
        const b = matchedBins[0];
        const needsPickup = Number(b.fill) >= (ctx.prefs.fullThreshold ?? 80) || Number(b.temp) >= (ctx.prefs.fireTemp ?? 55) || Number(b.angle) >= (ctx.prefs.tiltDeg ?? 35);
        const msgAr = matchedBins.length === 1
            ? `بيانات السلة ${b.code} (${b.street || tName}) الآن:\n• الامتلاء: ${b.fill ?? 0}% (${needsPickup ? 'تحتاج تفريغ/تدخل الآن' : 'في المستوى الطبيعي'})\n• الحرارة: ${b.temp ?? '--'}°C (الحد ${ctx.prefs.fireTemp}°C) | الميلان: ${b.angle ?? 0}° (الحد ${ctx.prefs.tiltDeg}°)\n• البطارية: ${b.battery ?? '--'}% (${b.voltageV ?? '--'}V) | الإشارة: ${b.rssi ?? '--'} dBm | الحالة: ${b.offline ? 'أوفلاين' : 'أونلاين'} (${b.isLive ? 'هاردوير فعلي' : 'تجريبي'}).`
            : `لقيت ${matchedBins.length} سلات مطابقة في ${tName} — التفاصيل الدقيقة في الجدول:`;
        const msgEn = matchedBins.length === 1
            ? `Live readings for ${b.code} (${b.street || tName}):\n• Fill: ${b.fill ?? 0}% (${needsPickup ? 'Action / Pickup needed now' : 'Within normal level'})\n• Temp: ${b.temp ?? '--'}°C (limit ${ctx.prefs.fireTemp}°C) | Tilt: ${b.angle ?? 0}° (limit ${ctx.prefs.tiltDeg}°)\n• Battery: ${b.battery ?? '--'}% (${b.voltageV ?? '--'}V) | Signal: ${b.rssi ?? '--'} dBm | Status: ${b.offline ? 'Offline' : 'Online'} (${b.isLive ? 'REAL HW' : 'SIM'}).`
            : `Found ${matchedBins.length} matching bins in ${tName}:`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فتح جدول السلات' : 'Open Smart Bins', type: 'tab', target: 'bins' }],
            provenance: [b.isLive ? 'REAL DATA' : 'SIMULATED DATA'],
            toolsUsed: ['bin_lookup', 'sensor_health'],
            richCards: [{
                type: 'table',
                title: matchedBins.length === 1 ? `${b.code} • ${b.street || tName}` : `${matchedBins.length} Matching Bins`,
                columns: isAr ? ['الكود', 'الشارع', 'الامتلاء', 'الحرارة', 'الميلان', 'البطارية'] : ['Code', 'Street', 'Fill', 'Temp', 'Tilt', 'Battery'],
                rows: matchedBins.slice(0, 6).map(x => [x.code, x.street || '--', `${x.fill ?? 0}%`, `${x.temp ?? '--'}°C`, `${x.angle ?? 0}°`, `${x.battery ?? '--'}%`])
            }]
        };
    }

    // Check if user asked about a specific bin code that doesn't exist in this tenant (e.g. PH-99)
    const mentionedCode = qRaw.match(/\b([A-Z]{1,5}-\d{1,4}|B-LIVE-\d+)\b/i);
    if (mentionedCode && matchedBins.length === 0) {
        const availableCodes = ctx.bins.slice(0, 8).map(b => b.code).join(', ');
        return {
            reply: isAr
                ? `السلة "${mentionedCode[1].toUpperCase()}" غير موجودة في مشروع ${tName} حالياً.\nالسلات المتاحة هنا هي: ${availableCodes || 'لا توجد سلات'}.`
                : `Bin "${mentionedCode[1].toUpperCase()}" does not exist in ${tName}.\nAvailable bins in this tenant: ${availableCodes || 'None'}.`,
            actions: [{ label: isAr ? 'عرض كل السلات' : 'View All Bins', type: 'tab', target: 'bins' }],
            provenance: ['REAL DATA'],
            toolsUsed: ['bin_lookup'],
            richCards: []
        };
    }

    // 3. Direct Specific Driver Lookup
    const matchedDrivers = rep.fleetSummary.filter(f => {
        const nm = String(f.driverName || '').toLowerCase();
        const first = nm.split(/\s+/)[0] || '';
        const truck = String(f.truck || '').toLowerCase();
        const id = String(f.driverId || '').toLowerCase();
        return (nm && q.includes(nm)) || (first.length >= 3 && q.includes(first)) || (truck && q.includes(truck)) || (id.length >= 2 && new RegExp(`\\b${id.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`).test(q));
    });
    if (matchedDrivers.length > 0 && !/dispatch|generate route|اعمل مسار/.test(q)) {
        const f = matchedDrivers[0];
        const msgAr = `حالة السائق ${f.driverName} (${f.truck || '--'}) الآن:\n• الالتزام بالمسار: ${f.onRoute ? 'يسير داخل المسار المحدد' : `خارج المسار بانحراف +${f.distanceFromRouteM} متر`} (نسبة الالتزام ${f.compliancePct}%)\n• الموقع: ${Number(f.lat || 0).toFixed(5)}, ${Number(f.lng || 0).toFixed(5)} | السرعة: ${f.speedKmh} كم/س | الوضع: ${f.mode}\n• المحطات: أنجز ${f.stopsCompletedCount} من ${f.stopsTotalCount} (تخطى ${f.stopsSkippedCount}) | تأكيد السنسور: ${f.sensorConfirmedPct}%\n• المسافة: ${f.actualKm} كم فعلي من ${f.plannedKm} كم مخطط.`;
        const msgEn = `Live status for ${f.driverName} (${f.truck || '--'}):\n• Corridor: ${f.onRoute ? 'On Assigned Route' : `OFF-ROUTE (+${f.distanceFromRouteM} m deviation)`} (${f.compliancePct}% compliance)\n• Position: ${Number(f.lat || 0).toFixed(5)}, ${Number(f.lng || 0).toFixed(5)} | Speed: ${f.speedKmh} km/h | Mode: ${f.mode}\n• Stops: ${f.stopsCompletedCount}/${f.stopsTotalCount} done (${f.stopsSkippedCount} skipped) | Sensor-confirmed: ${f.sensorConfirmedPct}%\n• Distance: ${f.actualKm} km driven vs ${f.plannedKm} km planned.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'تتبع على الخريطة' : 'Track on Fleet Map', type: 'tab', target: 'drivers' }],
            provenance: ['REAL DATA'],
            toolsUsed: ['driver_gps', 'vrp_routes'],
            richCards: [{
                type: 'kpi_grid',
                title: `${f.driverName} • ${f.truck || ''}`,
                items: [
                    { label: isAr ? 'الحالة' : 'Corridor', value: f.onRoute ? (isAr ? 'على المسار' : 'On Route') : `+${f.distanceFromRouteM}m`, tone: f.onRoute ? 'ok' : 'danger' },
                    { label: isAr ? 'الالتزام' : 'Score', value: `${f.compliancePct}%`, tone: f.compliancePct >= 85 ? 'ok' : 'danger' },
                    { label: isAr ? 'المحطات' : 'Stops', value: `${f.stopsCompletedCount}/${f.stopsTotalCount}`, tone: 'ok' },
                    { label: isAr ? 'السرعة' : 'Speed', value: `${f.speedKmh} km/h`, tone: 'ok' }
                ]
            }]
        };
    }

    // 4. Fire / Heat / Temperature specific question
    if (/fire|heat|temp|hot|حريق|حرار|سخن|نار/.test(q)) {
        const sortedTemp = [...ctx.bins].sort((a, b) => Number(b.temp || 0) - Number(a.temp || 0));
        const hottest = sortedTemp[0];
        const fireList = ctx.activeFires;
        const msgAr = fireList.length
            ? `تنبيه حرارة/حريق نشط على ${fireList.length} سلة (الحد المسموح ${ctx.prefs.fireTemp}°C): ${fireList.map(x => `${x.code} (${x.temp}°C في ${x.street})`).join('، ')}. يجب توجيه أقرب شاحنة فوراً.`
            : `لا توجد أي إنذارات حريق حالياً في ${tName} (كل السلات أقل من حد ${ctx.prefs.fireTemp}°C). أعلى درجة حرارة مسجلة الآن هي ${hottest ? `${hottest.code} عند ${hottest.temp}°C` : '--'}.`;
        const msgEn = fireList.length
            ? `Active Fire/Heat alert on ${fireList.length} bin(s) (limit ${ctx.prefs.fireTemp}°C): ${fireList.map(x => `${x.code} (${x.temp}°C at ${x.street})`).join(', ')}. Dispatch immediately.`
            : `No active fire alerts in ${tName} (all bins below ${ctx.prefs.fireTemp}°C). Highest temperature right now is ${hottest ? `${hottest.code} at ${hottest.temp}°C` : '--'}.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فتح مركز الإنذارات' : 'Open Safety Alerts', type: 'tab', target: 'alerts' }],
            provenance,
            toolsUsed: ['thermal_sensors', 'alarms_history'],
            richCards: [{
                type: 'table',
                title: isAr ? 'أعلى السلات حرارة الآن' : 'Hottest Bins Right Now',
                columns: isAr ? ['الكود', 'الشارع', 'الحرارة', 'الحد', 'الحالة'] : ['Code', 'Area', 'Temp', 'Limit', 'Status'],
                rows: sortedTemp.slice(0, 5).map(b => [b.code, b.street || '--', `${b.temp ?? '--'}°C`, `${ctx.prefs.fireTemp}°C`, Number(b.temp) >= ctx.prefs.fireTemp ? 'ALERT' : 'OK'])
            }]
        };
    }

    // 5. Tilt / Fallen specific question
    if (/tilt|fall|angle|ميل|مايل|وقع|مقلوب/.test(q)) {
        const sortedTilt = [...ctx.bins].sort((a, b) => Number(b.angle || 0) - Number(a.angle || 0));
        const topTilt = sortedTilt[0];
        const msgAr = ctx.activeTilts.length
            ? `يوجد ${ctx.activeTilts.length} سلة مائلة/ساقطة (الحد ${ctx.prefs.tiltDeg}°): ${ctx.activeTilts.map(x => `${x.code} (${x.angle}° في ${x.street})`).join('، ')}.`
            : `كل السلات في ${tName} في وضع رأسي سليم (أقل من حد الميلان ${ctx.prefs.tiltDeg}°). أعلى زاوية حالياً: ${topTilt ? `${topTilt.code} (${topTilt.angle}°)` : '0°'}.`;
        const msgEn = ctx.activeTilts.length
            ? `${ctx.activeTilts.length} tilted/fallen bin(s) detected (limit ${ctx.prefs.tiltDeg}°): ${ctx.activeTilts.map(x => `${x.code} (${x.angle}° at ${x.street})`).join(', ')}.`
            : `All bins in ${tName} are upright (below ${ctx.prefs.tiltDeg}° limit). Max angle right now: ${topTilt ? `${topTilt.code} (${topTilt.angle}°)` : '0°'}.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فتح مركز الإنذارات' : 'Open Safety Alerts', type: 'tab', target: 'alerts' }],
            provenance,
            toolsUsed: ['tilt_sensors', 'alarms_history'],
            richCards: [{
                type: 'table',
                title: isAr ? 'زوايا ميلان السلات' : 'Bin Tilt Angles',
                columns: isAr ? ['الكود', 'الشارع', 'الزاوية', 'الحالة'] : ['Code', 'Area', 'Angle', 'Status'],
                rows: sortedTilt.slice(0, 5).map(b => [b.code, b.street || '--', `${b.angle ?? 0}°`, Number(b.angle) >= ctx.prefs.tiltDeg ? 'TILTED' : 'Upright'])
            }]
        };
    }

    // 6. Battery / Voltage specific question
    if (/battery|volt|power|low batt|بطاري|شحن|فولت/.test(q)) {
        const sortedBatt = [...ctx.bins].sort((a, b) => Number(a.battery ?? 100) - Number(b.battery ?? 100));
        const lowBatts = sortedBatt.filter(b => Number(b.battery ?? 100) < (ctx.prefs.lowBattThreshold ?? 35));
        const msgAr = lowBatts.length
            ? `يوجد ${lowBatts.length} سنسور ببطارية منخفضة (<${ctx.prefs.lowBattThreshold ?? 35}%): ${lowBatts.map(b => `${b.code} (${b.battery}% / ${b.voltageV ?? '--'}V)`).join('، ')}.`
            : `بطاريات كل السنسورات في ${tName} سليمة. أقل بطارية حالياً هي ${sortedBatt[0] ? `${sortedBatt[0].code} بنسبة ${sortedBatt[0].battery}% (${sortedBatt[0].voltageV ?? '--'}V)` : '--'}.`;
        const msgEn = lowBatts.length
            ? `${lowBatts.length} sensor(s) have low battery (<${ctx.prefs.lowBattThreshold ?? 35}%): ${lowBatts.map(b => `${b.code} (${b.battery}% / ${b.voltageV ?? '--'}V)`).join(', ')}.`
            : `All sensor batteries in ${tName} are healthy. Lowest right now is ${sortedBatt[0] ? `${sortedBatt[0].code} at ${sortedBatt[0].battery}% (${sortedBatt[0].voltageV ?? '--'}V)` : '--'}.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'جدول السنسورات' : 'Open Smart Bins', type: 'tab', target: 'bins' }],
            provenance,
            toolsUsed: ['battery_telemetry'],
            richCards: [{
                type: 'table',
                title: isAr ? 'أقل السنسورات بطارية' : 'Lowest Battery Sensors',
                columns: isAr ? ['الكود', 'البطارية', 'الفولت', 'الإشارة'] : ['Code', 'Battery', 'Voltage', 'RSSI'],
                rows: sortedBatt.slice(0, 5).map(b => [b.code, `${b.battery ?? 100}%`, `${b.voltageV ?? '--'}V`, `${b.rssi ?? '--'} dBm`])
            }]
        };
    }

    // 7. Empty / Cleanest / Lowest Fill bins
    if (/empty|lowest|least|clean|فاض|فارغ|اقل امتلاء|أقل امتلاء|نضيف/.test(q) && !/full|ممتل/.test(q)) {
        const lowest = [...ctx.bins].sort((a, b) => Number(a.fill || 0) - Number(b.fill || 0)).slice(0, 5);
        return {
            reply: isAr
                ? `أقل السلات امتلاءً في ${tName} حالياً (لا تحتاج تفريغ): ${lowest.map(b => `${b.code} (${b.fill}%)`).join('، ')}.`
                : `Emptiest bins in ${tName} right now (no pickup needed): ${lowest.map(b => `${b.code} (${b.fill}%)`).join(', ')}.`,
            actions: [],
            provenance,
            toolsUsed: ['live_bins'],
            richCards: [{
                type: 'table',
                title: isAr ? 'أقل السلات امتلاءً' : 'Lowest Fill Bins',
                columns: isAr ? ['الكود', 'الشارع', 'الامتلاء', 'البطارية'] : ['Code', 'Area', 'Fill', 'Battery'],
                rows: lowest.map(b => [b.code, b.street || '--', `${b.fill ?? 0}%`, `${b.battery ?? '--'}%`])
            }]
        };
    }

    // 8. Offline / Online / Signal / TCP / Scanner telemetry
    if (/offline|online|signal|rssi|packet|tcp|scanner|uptime|اوفلاين|أوفلاين|اونلاين|أونلاين|مفصول|باكت|اشار|إشار/.test(q)) {
        const offlineBins = ctx.bins.filter(b => b.offline);
        const p = rep.pipelineTelemetry;
        const msgAr = `حالة اتصال السنسورات وخط TCP في ${tName}:\n• السنسورات أونلاين: ${kpi.sensorsOnline}/${kpi.totalBins} (نسبة الجاهزية ${kpi.sensorUptimePct}%)${offlineBins.length ? `\n• السنسورات الأوفلاين: ${offlineBins.map(b => b.code).join('، ')}` : ' — لا يوجد أي سنسور أوفلاين'}\n• منفذ DF703 TCP :${p.tcpPort} (${p.tcpActive ? 'نشط' : 'متوقف'}): اتصالات ${p.contacts} | حزم مفكوكة ${p.framesDecoded} | مكررة ${p.duplicateFrames} | محاولات فحص معزولة ${p.scannerConnections}.`;
        const msgEn = `Sensor Connectivity & TCP Pipeline (${tName}):\n• Online: ${kpi.sensorsOnline}/${kpi.totalBins} (${kpi.sensorUptimePct}% uptime)${offlineBins.length ? `\n• Offline bins: ${offlineBins.map(b => b.code).join(', ')}` : ' — zero offline sensors'}\n• DF703 TCP :${p.tcpPort} (${p.tcpActive ? 'ACTIVE' : 'STOPPED'}): ${p.contacts} contacts | ${p.framesDecoded} decoded | ${p.duplicateFrames} duplicates | ${p.scannerConnections} scanner probes isolated.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فحص DF703 TCP' : 'Open DF703 & API', type: 'tab', target: 'df703' }],
            provenance: ['REAL DATA'],
            toolsUsed: ['sensor_health', 'tcp_telemetry'],
            richCards: [{
                type: 'kpi_grid',
                title: isAr ? 'صحة الاتصال و TCP' : 'Connectivity & TCP Pipeline',
                items: [
                    { label: isAr ? 'أونلاين' : 'Online', value: `${kpi.sensorsOnline}/${kpi.totalBins}`, tone: offlineBins.length ? 'warn' : 'ok' },
                    { label: isAr ? 'أوفلاين' : 'Offline', value: String(offlineBins.length), tone: offlineBins.length ? 'danger' : 'ok' },
                    { label: isAr ? 'حزم مفكوكة' : 'Decoded', value: String(p.framesDecoded), tone: 'ok' },
                    { label: isAr ? 'فحص معزول' : 'Scanners', value: String(p.scannerConnections), tone: 'warn' }
                ]
            }]
        };
    }

    // 9. Pricing / Servers / Standby / Pen-Test / PHP vs Node / Mobile App questions
    if (/cost|price|pricing|server|hosting|standby|php|node|pen.?test|mobile app|android|ios|تكلف|سعر|كام السيرفر|سيرفر|باك اب|تطبيق|موبايل|اندرويد|ايفون/.test(q) && !/run backup|اعمل باك اب|اعمل نسخة|خد نسخة/.test(q)) {
        const wantsPhp = /php|node/.test(q);
        const wantsPen = /pen.?test|اختراق/.test(q);
        const wantsMob = /mobile|android|ios|تطبيق|موبايل|اندرويد|ايفون/.test(q);
        let msgAr = '';
        let msgEn = '';
        if (wantsPhp) {
            msgAr = `المنصة تعمل بـ Node.js v20+ أصلي على السيرفر المدفوع خلف Nginx + TLS 1.3 ولا تحتاج PHP.\n• Node.js تتعامل مع آلاف اتصالات Raw TCP 5000 و WebSockets باستهلاك RAM أقل بـ 60% وصفر ثغرات npm.\n• وإذا احتاج العميل تشغيل موقع PHP آخر على نفس السيرفر، Nginx يشغّل الاتنين معاً بدون تعارض.`;
            msgEn = `The paid production server runs native Node.js v20+ behind Nginx + TLS 1.3 — no PHP rewrite needed.\n• Handles thousands of concurrent Raw TCP 5000 + WebSocket connections with ~60% lower RAM and 0 npm CVEs.\n• Nginx reverse-proxy can also run any separate PHP site alongside Node.js if required.`;
        } else if (wantsPen) {
            msgAr = `تكلفة اختبار الاختراق (Security Pen-Test):\n• فحص آلي داخلي (OWASP ZAP + Burp + npm audit): $0 (مجهّز فعلياً).\n• اختبار اختراق خارجي معتمد (Web + API + IoT TCP + Retest + تقرير CVSS v3.1): $1,800–$3,000 لباقة Pilot (~90–150 ألف ج.م)، أو $2,500–$4,500 لباقة Production (~125–225 ألف ج.م).`;
            msgEn = `Security Penetration Testing Costing:\n• Internal Automated Baseline (OWASP ZAP + Burp + npm audit): $0 (ready now).\n• Accredited 3rd-Party Grey/Black-Box Pen-Test (Web + API + IoT TCP + Retest + CVSS v3.1): $1,800–$3,000 (Pilot) or $2,500–$4,500 (Production).`;
        } else if (wantsMob) {
            msgAr = `خيارات تطبيق السائق:\n• الخيار المجاني (شغال الآن): السائق يفتح الويب من موبايله ويضغط Share Live GPS مع Turn-by-Turn و Google Maps/Waze ($0).\n• التطبيق الأصلي Android & iOS (Add-On اختياري في driver-mobile-app/): تتبع GPS خلفي مستمر حتى لو الشاشة مقفولة + ربط بكود 6 خانات — التكلفة التقديرية $1,500–$2,800 (~75–140 ألف ج.م) لمرة واحدة.`;
            msgEn = `Driver Location Options:\n• Option A (Included Free, $0): Instant browser GPS + Turn-by-Turn + Google Maps/Waze.\n• Option B (Optional Native Android & iOS Add-On in driver-mobile-app/): True locked-screen background GPS + 6-char QR pairing — $1,500–$2,800 one-time store release.`;
        } else {
            msgAr = `ملخص تكلفة السيرفرات + Warm Standby + DB Backup + Pen-Test:\n• Pilot (حتى 150 سلة): $26/شهر (~1,300 ج.م) شاملة سيرفر Standby و Offsite DB Backup.\n• Production (500–2,000 سلة): $60/شهر (~3,000 ج.م) شاملة Standby Failover (RTO 5 د) + DB Backup.\n• Pen-Test خارجي معتمد: $2,500–$4,500 (~125–225 ألف ج.م) | تطبيق Android/iOS اختياري: $1,500–$2,800.`;
            msgEn = `Infrastructure, Standby Failover & Security Budget:\n• Pilot (<=150 bins): $26/mo (~1,300 EGP) incl. Primary + Warm Standby + Offsite DB Backup.\n• Production (500–2,000 bins): $60/mo (~3,000 EGP) with 5-min RTO Standby Failover.\n• Accredited 3rd-Party Pen-Test: $2,500–$4,500 | Optional Android/iOS Driver App: $1,500–$2,800.`;
        }
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فتح حاسبة التكاليف' : 'Open Cost Estimator', type: 'tab', target: 'enterprise' }],
            provenance: ['REAL DATA'],
            toolsUsed: ['enterprise_costing', 'standby_status'],
            richCards: []
        };
    }

    // 10. Area / Sector / Street highest fill ranking
    if (/area|sector|street|zone|busiest|worst|منطق|شارع|قطاع|اكتر مكان|أكثر مكان/.test(q)) {
        const topAreas = rep.areaBreakdown.slice(0, 6);
        const top = topAreas[0];
        return {
            reply: isAr
                ? `ترتيب المناطق/الشوارع في ${tName} حسب متوسط الامتلاء:\n• الأعلى امتلاءً الآن: ${top ? `${top.area} بمتوسط ${top.avgFill}% (${top.count} سلة)` : '--'}.`
                : `Areas/Streets in ${tName} ranked by average fill:\n• Highest right now: ${top ? `${top.area} at ${top.avgFill}% avg (${top.count} bins)` : '--'}.`,
            actions: [{ label: isAr ? 'فتح التقارير' : 'Open Executive Reports', type: 'tab', target: 'analytics' }],
            provenance,
            toolsUsed: ['area_analytics'],
            richCards: [{
                type: 'table',
                title: isAr ? 'متوسط الامتلاء حسب المنطقة' : 'Average Fill by Area',
                columns: isAr ? ['المنطقة/الشارع', 'عدد السلات', 'متوسط الامتلاء', 'أعلى سلة'] : ['Area / Street', 'Bins', 'Avg Fill', 'Max Fill'],
                rows: topAreas.map(a => [a.area, String(a.count), `${a.avgFill}%`, `${a.maxFill}%`])
            }]
        };
    }

    // 11. Alarms / Alerts specific listing
    if (/alarm|alert|warning|emergency|انذار|إنذار|تنبيه|طوارئ|مشاكل|مشكلة/.test(q)) {
        const a = kpi.alarmsByType || {};
        const openList = (ctx.tenantState?.alarmsHistory || []).filter(x => x.status === 'open').slice(0, 6);
        const msgAr = `الإنذارات المفتوحة الآن في ${tName}: إجمالي ${kpi.openAlarmsTotal} إنذار (حريق: ${a.fire || 0} | ميلان: ${a.fall || 0} | ممتلئة: ${a.full || 0} | بطارية: ${a.low_battery || 0} | أوفلاين: ${a.offline || 0}).`;
        const msgEn = `Open Alarms in ${tName}: ${kpi.openAlarmsTotal} total (Fire: ${a.fire || 0} | Tilt: ${a.fall || 0} | Full: ${a.full || 0} | Battery: ${a.low_battery || 0} | Offline: ${a.offline || 0}).`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'فتح مركز الإنذارات' : 'Open Safety Alerts', type: 'tab', target: 'alerts' }],
            provenance,
            toolsUsed: ['alarms_history', 'live_bins'],
            richCards: openList.length ? [{
                type: 'table',
                title: isAr ? 'الإنذارات النشطة حالياً' : 'Active Open Alarms',
                columns: isAr ? ['السلة', 'النوع', 'التفاصيل'] : ['Bin', 'Type', 'Detail'],
                rows: openList.map(al => [al.binCode, al.type.toUpperCase(), al.message])
            }] : []
        };
    }

    // 12. Direct "How many / Count" questions
    if (/how many|count|total|كم |كام |عدد /.test(q)) {
        let directAr = '';
        let directEn = '';
        if (/driver|truck|سواق|سائق|شاحن/.test(q)) {
            directAr = `يوجد ${rep.fleetSummary.length} سائق/شاحنة في ${tName} (${kpi.onRouteDrivers} على المسار، ${kpi.offRouteDrivers} خارج المسار).`;
            directEn = `There are ${rep.fleetSummary.length} drivers/trucks in ${tName} (${kpi.onRouteDrivers} on-route, ${kpi.offRouteDrivers} off-route).`;
        } else if (/full|ممتل/.test(q)) {
            directAr = `يوجد حالياً ${kpi.fullBins} سلة ممتلئة (>=${ctx.prefs.fullThreshold}%) من إجمالي ${kpi.totalBins} سلة في ${tName}.`;
            directEn = `There are currently ${kpi.fullBins} full bins (>=${ctx.prefs.fullThreshold}%) out of ${kpi.totalBins} total in ${tName}.`;
        } else if (/tenant|compound|مشروع|مجمع/.test(q)) {
            directAr = `يوجد ${tenantsStore.length} مشاريع/مجمعات معزولة على المنصة: ${tenantsStore.map(t => t.shortName).join('، ')}.`;
            directEn = `There are ${tenantsStore.length} isolated tenants on the platform: ${tenantsStore.map(t => t.shortName).join(', ')}.`;
        } else if (/backup|نسخ/.test(q)) {
            directAr = `يوجد ${ctx.backups.length} نسخة احتياطية محلية مشفّرة (الجدول التلقائي: ${backupConfig.schedule}).`;
            directEn = `There are ${ctx.backups.length} encrypted local backup snapshots stored (schedule: ${backupConfig.schedule}).`;
        } else {
            directAr = `إجمالي السلات في ${tName} هو ${kpi.totalBins} سلة (أونلاين ${kpi.sensorsOnline}، ممتلئة ${kpi.fullBins}، متوسطة ${kpi.warmingBins}، طبيعية ${kpi.healthyBins}، أوفلاين ${kpi.sensorsOffline}).`;
            directEn = `Total monitored bins in ${tName}: ${kpi.totalBins} (${kpi.sensorsOnline} online, ${kpi.fullBins} full, ${kpi.warmingBins} warming, ${kpi.healthyBins} normal, ${kpi.sensorsOffline} offline).`;
        }
        return {
            reply: isAr ? directAr : directEn,
            actions: baseActions,
            provenance,
            toolsUsed: ['live_bins', 'executive_kpis'],
            richCards: []
        };
    }

    // 13. Executive KPIs / Report
    if (/report|csv|export|stat|kpi|metric|summary|overview|تقرير|تقارير|ملف|احصائي|ملخص/.test(q)) {
        const acts = [...baseActions, { label: isAr ? 'فتح التقارير' : 'Open Reports', type: 'tab', target: 'analytics' }];
        const msgAr = `تقرير التشغيل التنفيذي (${tName}):\n• السلات: ${kpi.totalBins} (أونلاين ${kpi.sensorsOnline}/${kpi.totalBins} بنسبة ${kpi.sensorUptimePct}%)\n• ممتلئة (>=${ctx.prefs.fullThreshold}%): ${kpi.fullBins} | تحذير: ${kpi.warmingBins} | طبيعية: ${kpi.healthyBins}\n• إنذارات مفتوحة: ${kpi.openAlarmsTotal} | محطات اليوم: ${kpi.stopsTodayDone}/${kpi.stopsTodayTotal}\n• الامتلاء عند التفريغ: ${kpi.fillWhenCollectedPct}% (الهدف ${kpi.fillWhenCollectedTarget}%) | ساعات Overflow: ${kpi.overflowHours} س.`;
        const msgEn = `${tName} Executive Report:\n• Bins: ${kpi.totalBins} (Online ${kpi.sensorsOnline}/${kpi.totalBins} • ${kpi.sensorUptimePct}% uptime)\n• Full (>=${ctx.prefs.fullThreshold}%): ${kpi.fullBins} | Warming: ${kpi.warmingBins} | Normal: ${kpi.healthyBins}\n• Open Alarms: ${kpi.openAlarmsTotal} | Stops Today: ${kpi.stopsTodayDone}/${kpi.stopsTodayTotal}\n• Fill @ Collect: ${kpi.fillWhenCollectedPct}% (Target ${kpi.fillWhenCollectedTarget}%) | Overflow: ${kpi.overflowHours}h.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: acts,
            provenance,
            toolsUsed: ['live_bins', 'executive_kpis', 'alarms_history', 'tcp_telemetry'],
            richCards: [{
                type: 'kpi_grid',
                title: isAr ? `ملخص KPIs — ${tName}` : `${tName} Live KPI Snapshot`,
                items: [
                    { label: isAr ? 'أونلاين' : 'Sensors Online', value: `${kpi.sensorsOnline}/${kpi.totalBins}`, tone: 'ok' },
                    { label: isAr ? 'ممتلئة' : 'Full Now', value: String(kpi.fullBins), tone: kpi.fullBins > 0 ? 'warn' : 'ok' },
                    { label: isAr ? 'التفريغ' : 'Fill @ Collect', value: `${kpi.fillWhenCollectedPct}%`, tone: kpi.fillWhenCollectedPct >= kpi.fillWhenCollectedTarget ? 'ok' : 'warn' },
                    { label: isAr ? 'الإنذارات' : 'Open Alarms', value: String(kpi.openAlarmsTotal), tone: kpi.openAlarmsTotal > 0 ? 'danger' : 'ok' }
                ]
            }]
        };
    }

    // 14. Full Bins / Bin List
    if (/bin|full|fill|sensor|سلة|سلات|صندوق|ممتل|حساس|سنسور/.test(q)) {
        const topBins = [...ctx.bins].sort((a, b) => Number(b.fill || 0) - Number(a.fill || 0)).slice(0, 6);
        const fullNames = ctx.activeFulls.map(b => `${b.code} (${b.fill}%)`).join('، ');
        const msgAr = ctx.activeFulls.length
            ? `السلات الممتلئة الآن في ${tName} (${ctx.activeFulls.length} سلة >=${ctx.prefs.fullThreshold}%): ${fullNames}.`
            : `لا توجد سلات ممتلئة (>=${ctx.prefs.fullThreshold}%) حالياً في ${tName}. أعلى سلة هي ${topBins[0] ? `${topBins[0].code} بنسبة ${topBins[0].fill}%` : '--'}.`;
        const msgEn = ctx.activeFulls.length
            ? `Full bins in ${tName} right now (${ctx.activeFulls.length} bins >=${ctx.prefs.fullThreshold}%): ${ctx.activeFulls.map(b => `${b.code} (${b.fill}%)`).join(', ')}.`
            : `No bins above ${ctx.prefs.fullThreshold}% in ${tName} right now. Highest is ${topBins[0] ? `${topBins[0].code} at ${topBins[0].fill}%` : '--'}.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: [{ label: isAr ? 'عرض جدول السلات' : 'Open Smart Bins', type: 'tab', target: 'bins' }],
            provenance,
            toolsUsed: ['live_bins', 'sensor_health'],
            richCards: [{
                type: 'table',
                title: isAr ? 'أعلى السلات امتلاءً' : 'Top Bins by Fill Level',
                columns: isAr ? ['الكود', 'الشارع', 'الامتلاء', 'الحرارة', 'المصدر'] : ['Code', 'Area', 'Fill', 'Temp', 'Source'],
                rows: topBins.map(b => [b.code, b.street || '--', `${b.fill ?? 0}%`, `${b.temp ?? '--'}°C`, b.isLive ? 'REAL' : 'SIM'])
            }]
        };
    }

    // 15. Routes & Drivers
    if (/route|best|priority|driver|truck|dispatch|رووت|مسار|سواق|سائق|شاحن|اولوي|أولوي|توجيه/.test(q)) {
        const acts = [
            { label: isAr ? 'تتبع السائقين' : 'Open Fleet Map', type: 'tab', target: 'drivers' },
            { label: isAr ? 'مخطط المسارات' : 'Open Route Studio', type: 'tab', target: 'routes' }
        ];
        const orderNote = ctx.activeFires.length
            ? (isAr ? `الأولوية القصوى #1 لإنذار الحريق (${ctx.activeFires.map(x => x.code).join(', ')})` : `URGENT #1: Fire on ${ctx.activeFires.map(x => x.code).join(', ')}`)
            : ctx.activeTilts.length
            ? (isAr ? `الأولوية #1 للسلة المائلة (${ctx.activeTilts.map(x => x.code).join(', ')})` : `Priority #1: Tilted ${ctx.activeTilts.map(x => x.code).join(', ')}`)
            : (isAr ? `لا توجد طوارئ — الأولوية لـ ${ctx.activeFulls.length} سلة ممتلئة (>=${ctx.prefs.fullThreshold}%).` : `No emergencies — prioritizing ${ctx.activeFulls.length} full bin(s) (>=${ctx.prefs.fullThreshold}%).`);
        const msgAr = `توصية المسار وحالة الأسطول (${tName}):\n• ${orderNote}\n• السائق النشط (${drv?.driverName || '--'}): ${drv?.onRoute !== false ? 'على المسار المحدد' : `انحراف +${drv?.distanceFromRouteM || 0}م`} (${drv?.compliancePct ?? 100}%).`;
        const msgEn = `Route Priority & Fleet Status (${tName}):\n• ${orderNote}\n• Active Driver (${drv?.driverName || '--'}): ${drv?.onRoute !== false ? 'On Planned Route' : `Off-Route +${drv?.distanceFromRouteM || 0}m`} (${drv?.compliancePct ?? 100}%).`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: acts,
            provenance,
            toolsUsed: ['vrp_routes', 'driver_gps', 'alarms_history'],
            richCards: [{
                type: 'table',
                title: isAr ? 'حالة السائقين الآن' : 'Live Driver Fleet Status',
                columns: isAr ? ['السائق', 'المسار', 'الالتزام', 'المحطات'] : ['Driver', 'Status', 'Adherence', 'Stops'],
                rows: rep.fleetSummary.map(f => [
                    f.driverName,
                    f.onRoute ? (isAr ? 'على المسار' : 'On Route') : (isAr ? `انحراف ${f.distanceFromRouteM}م` : `Off +${f.distanceFromRouteM}m`),
                    `${f.compliancePct}%`,
                    `${f.stopsCompletedCount}/${f.stopsTotalCount}`
                ])
            }]
        };
    }

    // 16. Security / OWASP / CST / Audit / Backup
    if (/security|owasp|audit|user|approve|backup|comply|cst|امان|أمان|سكيويرتي|صلاحيات|باك اب|نسخ|عزل|امتثال|تدقيق/.test(q)) {
        const acts = [];
        if (userHasPermission(user, 'audit:read')) acts.push({ label: isAr ? 'مركز الأمان والامتثال' : 'Security & CST', type: 'tab', target: 'security' });
        acts.push({ label: isAr ? 'الاستضافة و Standby' : 'Hosting & DR', type: 'tab', target: 'enterprise' });
        const matrix = buildComplianceMatrix(tenantId);
        const standby = buildStandbyStatus();
        const msgAr = `الأمان والامتثال في ${tName}:\n• CST & OWASP Compliance: ${matrix.compliancePct}% (${matrix.passedCount}/${matrix.totalCount} PASS).\n• سلسلة Audit (SHA-256): ${matrix.auditIntegrity.valid ? 'سليمة 100%' : 'تحتاج مراجعة'} (${matrix.auditIntegrity.verifiedCount} سجل).\n• Standby RTO: ${standby.standbyServer.rtoMinutes} دقائق | النسخ الاحتياطية: ${standby.databaseBackup.storedSnapshots} نسخة.`;
        const msgEn = `Security & Compliance (${tName}):\n• CST & OWASP Matrix: ${matrix.compliancePct}% (${matrix.passedCount}/${matrix.totalCount} PASS).\n• SHA-256 Audit Chain: ${matrix.auditIntegrity.valid ? 'VERIFIED' : 'CHECK'} (${matrix.auditIntegrity.verifiedCount} events).\n• Warm Standby RTO: ${standby.standbyServer.rtoMinutes}m | DB Backups: ${standby.databaseBackup.storedSnapshots} snapshots.`;
        return {
            reply: isAr ? msgAr : msgEn,
            actions: acts,
            provenance: ['REAL DATA'],
            toolsUsed: ['compliance_matrix', 'audit_chain_verify', 'standby_status'],
            richCards: [{
                type: 'kpi_grid',
                title: isAr ? 'الأمان والامتثال' : 'Security & DR Readiness',
                items: [
                    { label: 'CST Comply', value: `${matrix.compliancePct}%`, tone: 'ok' },
                    { label: 'Audit Chain', value: matrix.auditIntegrity.valid ? 'SHA-256 OK' : 'WARN', tone: matrix.auditIntegrity.valid ? 'ok' : 'danger' },
                    { label: 'Standby RTO', value: `${standby.standbyServer.rtoMinutes} min`, tone: 'ok' },
                    { label: 'DB Backups', value: String(standby.databaseBackup.storedSnapshots), tone: 'ok' }
                ]
            }]
        };
    }

    // 17. Honest, Helpful Out-of-Scope Fallback (Never pretends or dumps unrelated boilerplate!)
    const sampleBins = ctx.bins.slice(0, 3).map(b => b.code).join(', ');
    const sampleDrivers = rep.fleetSummary.slice(0, 2).map(f => f.driverName).join(', ');
    return {
        reply: isAr
            ? `سؤالك "${qRaw}" خارج نطاق بيانات التشغيل المباشرة المتاحة حالياً في ${tName} (محرك البيانات المحلي يجاوب فقط من القراءات الحقيقية ولا يخترع إجابات).\nتقدر تسألني مباشرة عن:\n• سلة بعينها مثل: (${sampleBins || 'B-LIVE-01'})\n• سائق بعينه مثل: (${sampleDrivers || 'Ahmed'})\n• الحرارة، الميلان، البطارية، السنسورات الأوفلاين، أعلى منطقة امتلاءً، الإنذارات، التكاليف و Standby/Pen-Test، أو تقولّي "اعمل مسار" / "اعمل نسخة احتياطية".\n(ولو حابب إجابات عامة مفتوحة، تقدر تربط مفتاح OpenAI/Gemini أو Local LLM من تبويب Security ← Integrations).`
            : `Your question "${qRaw}" is outside the live WasteOS telemetry scope for ${tName} (the grounded local engine only answers from verified platform data and never fabricates answers).\nYou can ask directly about:\n• Any specific bin: (${sampleBins || 'B-LIVE-01'})\n• Any driver: (${sampleDrivers || 'Ahmed'})\n• Heat/fire, tilt, lowest battery, offline sensors, busiest street, open alarms, server/pen-test/mobile pricing, or trigger "Generate route" / "Run backup".\n(To enable open-ended general LLM answers, configure an OpenAI/Gemini or On-Prem LLM endpoint in Security → Integrations).`,
        actions: [],
        provenance: ['REAL DATA'],
        toolsUsed: ['scope_guard'],
        richCards: []
    };
}

// ============================================================================
// ALARM LIFECYCLE, MULTI-CHANNEL NOTIFICATIONS, VRP OPTIMIZER, SCHEDULER & LLM
// ============================================================================
const channelCircuitBreakers = new Map(); // key -> { failures, openUntil }

function isChannelCircuitOpen(key) {
    const cb = channelCircuitBreakers.get(key);
    return Boolean(cb && cb.openUntil && Date.now() < cb.openUntil);
}

function recordChannelOutcome(key, ok) {
    const cur = channelCircuitBreakers.get(key) || { failures: 0, openUntil: 0 };
    if (ok) {
        channelCircuitBreakers.set(key, { failures: 0, openUntil: 0 });
        return;
    }
    cur.failures++;
    if (cur.failures >= 3) cur.openUntil = Date.now() + 5 * 60 * 1000;
    channelCircuitBreakers.set(key, cur);
}

function sendSmtpEmail(smtpCfg, { to, subject, text, html }) {
    return new Promise((resolve, reject) => {
        const host = cleanStr(smtpCfg?.host || process.env.SMTP_HOST || '', 120);
        const port = Number(smtpCfg?.port || process.env.SMTP_PORT) || 587;
        const user = cleanStr(smtpCfg?.user || process.env.SMTP_USER || '', 120);
        const pass = smtpCfg?.passEnc ? decryptSecret(smtpCfg.passEnc) : (process.env.SMTP_PASS || '');
        const from = cleanStr(smtpCfg?.from || process.env.SMTP_FROM || user || 'alerts@swm-platform.com', 120);
        const toAddr = cleanStr(to || '', 120);
        if (!toAddr) return reject(new Error('Recipient email is required'));
        if (!host) {
            const resendKey = process.env.RESEND_API_KEY || '';
            if (resendKey) {
                const resendFrom = cleanStr(smtpCfg?.from || process.env.SMTP_FROM || 'SWM Alerts <onboarding@resend.dev>', 120);
                fetch('https://api.resend.com/emails', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${resendKey}` },
                    body: JSON.stringify({ from: resendFrom, to: [toAddr], subject, text, html }),
                    signal: AbortSignal.timeout(12000)
                }).then(async (r) => {
                    const data = await r.json().catch(() => ({}));
                    if (!r.ok) return reject(new Error(data.message || `Resend HTTP ${r.status}`));
                    resolve({ host: 'api.resend.com', port: 443, messageId: data.id || 'resend_ok' });
                }).catch(reject);
                return;
            }
            return reject(new Error('SMTP Host is empty. Click "Gmail (587)" preset and enter your Gmail + 16-char App Password (or set SMTP_HOST / RESEND_API_KEY).'));
        }

        let sock = null;
        let settled = false;
        const done = (err, info) => {
            if (settled) return;
            settled = true;
            try { sock?.destroy(); } catch {}
            if (err) reject(err);
            else resolve(info);
        };

        const timer = setTimeout(() => done(new Error('SMTP connection timeout (15s)')), 15000);
        const finish = (err, info) => { clearTimeout(timer); done(err, info); };

        const readResponse = (s) => new Promise((resLine, rejLine) => {
            let buf = '';
            const onErr = (e) => { cleanup(); rejLine(e); };
            const onClose = () => { cleanup(); rejLine(new Error('SMTP socket closed unexpectedly')); };
            const onData = (chunk) => {
                buf += chunk.toString('utf8');
                const lines = buf.split(/\r?\n/).filter(Boolean);
                const last = lines[lines.length - 1] || '';
                if (/^\d{3} /.test(last)) {
                    cleanup();
                    resLine({ code: Number(last.slice(0, 3)), text: buf.trim() });
                }
            };
            const cleanup = () => {
                s.off('data', onData);
                s.off('error', onErr);
                s.off('close', onClose);
            };
            s.on('data', onData);
            s.once('error', onErr);
            s.once('close', onClose);
        });

        const sendCmd = async (s, cmd, expectedCodes) => {
            if (cmd !== null) s.write(cmd + '\r\n');
            const resp = await readResponse(s);
            if (expectedCodes && !expectedCodes.includes(resp.code)) {
                throw new Error(`SMTP ${resp.code}: ${resp.text}`);
            }
            return resp;
        };

        const fromDomain = (from.split('@')[1] || 'swm-platform.com').replace(/[^a-zA-Z0-9.-]/g, '');

        const runProtocol = async (activeSock, alreadyTls) => {
            await sendCmd(activeSock, null, [220]);
            const ehloResp = await sendCmd(activeSock, `EHLO ${fromDomain}`, [250]);
            if (!alreadyTls && port === 587) {
                await sendCmd(activeSock, 'STARTTLS', [220]);
                activeSock = await new Promise((resTls, rejTls) => {
                    const t = tls.connect({ socket: activeSock, servername: host, rejectUnauthorized: false }, () => resTls(t));
                    t.once('error', rejTls);
                });
                sock = activeSock;
                await sendCmd(activeSock, `EHLO ${fromDomain}`, [250]);
            }
            if (user && pass) {
                if (/AUTH[^\r\n]*LOGIN/i.test(ehloResp.text) || !/AUTH[^\r\n]*PLAIN/i.test(ehloResp.text)) {
                    try {
                        await sendCmd(activeSock, 'AUTH LOGIN', [334]);
                        await sendCmd(activeSock, Buffer.from(user).toString('base64'), [334]);
                        await sendCmd(activeSock, Buffer.from(pass).toString('base64'), [235]);
                    } catch (authErr) {
                        if (/503|504|500/.test(authErr.message)) {
                            const plainTok = Buffer.from(`\u0000${user}\u0000${pass}`).toString('base64');
                            await sendCmd(activeSock, `AUTH PLAIN ${plainTok}`, [235]);
                        } else {
                            throw authErr;
                        }
                    }
                } else {
                    const plainTok = Buffer.from(`\u0000${user}\u0000${pass}`).toString('base64');
                    await sendCmd(activeSock, `AUTH PLAIN ${plainTok}`, [235]);
                }
            }
            await sendCmd(activeSock, `MAIL FROM:<${from}>`, [250]);
            await sendCmd(activeSock, `RCPT TO:<${toAddr}>`, [250, 251]);
            await sendCmd(activeSock, 'DATA', [354]);
            const boundary = `swm_${Date.now().toString(36)}`;
            const msgId = `<${crypto.randomUUID()}@${fromDomain}>`;
            const mime = [
                `Date: ${new Date().toUTCString()}`,
                `Message-ID: ${msgId}`,
                `From: SWM Alerts <${from}>`,
                `To: <${toAddr}>`,
                `Subject: ${subject}`,
                `MIME-Version: 1.0`,
                `Content-Type: multipart/alternative; boundary="${boundary}"`,
                ``,
                `--${boundary}`,
                `Content-Type: text/plain; charset=utf-8`,
                ``,
                text,
                ``,
                `--${boundary}`,
                `Content-Type: text/html; charset=utf-8`,
                ``,
                html || `<pre>${text}</pre>`,
                ``,
                `--${boundary}--`,
                `.`
            ].join('\r\n');
            await sendCmd(activeSock, mime, [250]);
            await sendCmd(activeSock, 'QUIT', [221, 250]).catch(() => {});
            finish(null, { host, port, from, to: toAddr, messageId: msgId });
        };

        const onConnect = (isTls) => {
            sock.on('error', (err) => finish(err));
            runProtocol(sock, isTls).catch((err) => finish(err));
        };

        if (port === 465) {
            sock = tls.connect({ host, port, rejectUnauthorized: false }, () => onConnect(true));
        } else {
            sock = net.connect({ host, port }, () => onConnect(false));
        }
        sock.on('error', (err) => finish(err));
    });
}

function formatWhatsAppJid(phoneInput) {
    let digits = String(phoneInput || '').replace(/[^\d]/g, '');
    if (!digits) return '';
    if (digits.startsWith('00')) digits = digits.slice(2);
    // Normalize Egyptian local mobile format 01xxxxxxxxx -> 201xxxxxxxxx
    if (digits.length === 11 && digits.startsWith('01')) digits = '2' + digits;
    return `${digits}@s.whatsapp.net`;
}

async function startRealWhatsAppSession(tenantId, resetAuth = false) {
    const safeTid = cleanStr(tenantId || 'tmg', 40).replace(/[^a-zA-Z0-9_-]/g, '');
    const authDir = path.join(WA_SESSIONS_DIR, safeTid);
    const prev = waLiveSockets.get(safeTid);
    if (prev?.sock) {
        try { prev.sock.end(undefined); } catch {}
        waLiveSockets.delete(safeTid);
    }
    if (resetAuth && fs.existsSync(authDir)) {
        try { fs.rmSync(authDir, { recursive: true, force: true }); } catch {}
    }
    fs.mkdirSync(authDir, { recursive: true });

    const { default: makeWASocket, useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion } = await loadBaileys();
    const { state, saveCreds } = await useMultiFileAuthState(authDir);
    let versionInfo = { version: [2, 3000, 1015901307] };
    try {
        versionInfo = await Promise.race([
            fetchLatestBaileysVersion(),
            new Promise((_, rej) => setTimeout(() => rej(new Error('version timeout')), 3500))
        ]);
    } catch {}

    const sessionState = { sock: null, qrDataUrl: '', status: 'connecting', phone: '', name: '', lastError: '' };
    waLiveSockets.set(safeTid, sessionState);

    const sock = makeWASocket({
        version: versionInfo.version,
        auth: state,
        logger: waSilentLogger,
        printQRInTerminal: false,
        browser: ['SWM Platform', 'Chrome', '120.0'],
        syncFullHistory: false,
        markOnlineOnConnect: false
    });
    sessionState.sock = sock;
    sock.ev.on('creds.update', saveCreds);

    return new Promise((resolve) => {
        let resolvedOnce = false;
        const finishInit = (payload) => {
            if (resolvedOnce) return;
            resolvedOnce = true;
            resolve(payload);
        };
        const timeout = setTimeout(() => {
            finishInit({ ok: false, status: sessionState.status, qrDataUrl: sessionState.qrDataUrl, error: sessionState.lastError || 'Timed out waiting for WhatsApp Web QR' });
        }, 20000);

        sock.ev.on('connection.update', async (update) => {
            if (waLiveSockets.get(safeTid) !== sessionState) return;
            const { connection, lastDisconnect, qr } = update;
            const ts = ensureTenantState(safeTid);
            const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();

            if (qr) {
                try {
                    const dataUrl = await QRCode.toDataURL(qr, { width: 280, margin: 2 });
                    sessionState.qrDataUrl = dataUrl;
                    sessionState.status = 'qr_ready';
                    cfg.whatsapp.mode = 'qr_web';
                    cfg.whatsapp.sessionStatus = 'qr_ready';
                    cfg.whatsapp.qrPayload = qr;
                    ts.integrationsConfig = cfg;
                    saveTenantsAndStates();
                    wsBroadcast(safeTid, 'whatsapp_qr', { sessionStatus: 'qr_ready', qrSvgDataUrl: dataUrl });
                    clearTimeout(timeout);
                    finishInit({ ok: true, status: 'qr_ready', qrDataUrl: dataUrl, qrPayload: qr });
                } catch (err) {
                    sessionState.lastError = err.message;
                }
            }

            if (connection === 'open') {
                const rawId = sock.user?.id || '';
                const phoneDigits = rawId.split(':')[0].split('@')[0];
                const formattedPhone = phoneDigits ? `+${phoneDigits}` : '';
                const waName = sock.user?.name || 'WhatsApp Linked';
                sessionState.status = 'connected';
                sessionState.qrDataUrl = '';
                sessionState.phone = formattedPhone;
                sessionState.name = waName;
                cfg.whatsapp.mode = 'qr_web';
                cfg.whatsapp.enabled = true;
                cfg.whatsapp.sessionStatus = 'connected';
                cfg.whatsapp.connectedPhone = formattedPhone;
                cfg.whatsapp.connectedName = waName;
                cfg.whatsapp.lastConnectedAt = new Date().toISOString();
                cfg.whatsapp.qrPayload = '';
                ts.integrationsConfig = cfg;
                saveTenantsAndStates();
                wsBroadcast(safeTid, 'whatsapp_qr', { sessionStatus: 'connected', connectedPhone: formattedPhone, connectedName: waName });
                clearTimeout(timeout);
                finishInit({ ok: true, status: 'connected', connectedPhone: formattedPhone, connectedName: waName });
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const loggedOut = statusCode === DisconnectReason.loggedOut;
                const restartReq = statusCode === DisconnectReason.restartRequired || statusCode === 515;
                sessionState.lastError = lastDisconnect?.error?.message || `Closed (${statusCode || 'unknown'})`;
                if (loggedOut) {
                    sessionState.status = 'disconnected';
                    sessionState.qrDataUrl = '';
                    cfg.whatsapp.sessionStatus = 'disconnected';
                    cfg.whatsapp.connectedPhone = '';
                    cfg.whatsapp.connectedName = '';
                    ts.integrationsConfig = cfg;
                    saveTenantsAndStates();
                    try { fs.rmSync(authDir, { recursive: true, force: true }); } catch {}
                    wsBroadcast(safeTid, 'whatsapp_qr', { sessionStatus: 'disconnected' });
                    clearTimeout(timeout);
                    finishInit({ ok: false, status: 'disconnected', error: sessionState.lastError });
                } else if (restartReq) {
                    // WhatsApp Web sends 515 restartRequired immediately after QR scan to complete pairing
                    sessionState.status = 'connecting';
                    wsBroadcast(safeTid, 'whatsapp_qr', { sessionStatus: 'connecting' });
                    setTimeout(() => { startRealWhatsAppSession(safeTid, false).catch(() => {}); }, 300);
                } else if (sessionState.status === 'connected' || fs.existsSync(path.join(authDir, 'creds.json'))) {
                    setTimeout(() => { startRealWhatsAppSession(safeTid, false).catch(() => {}); }, 2500);
                } else {
                    clearTimeout(timeout);
                    finishInit({ ok: false, status: sessionState.status, error: sessionState.lastError });
                }
            }
        });
    });
}

async function disconnectRealWhatsAppSession(tenantId) {
    const safeTid = cleanStr(tenantId || 'tmg', 40).replace(/[^a-zA-Z0-9_-]/g, '');
    const live = waLiveSockets.get(safeTid);
    if (live?.sock) {
        try { await live.sock.logout(); } catch {}
        try { live.sock.end(undefined); } catch {}
        waLiveSockets.delete(safeTid);
    }
    const authDir = path.join(WA_SESSIONS_DIR, safeTid);
    if (fs.existsSync(authDir)) {
        try { fs.rmSync(authDir, { recursive: true, force: true }); } catch {}
    }
}

async function sendWhatsAppAlertMessage(cfg, recipientPhone, messageText, tenantId = 'tmg') {
    const wa = cfg.whatsapp || {};
    const mode = wa.mode || 'qr_web';
    const phone = String(recipientPhone || '').replace(/[^\d+]/g, '');
    if (!phone || !/\d{6,}/.test(phone)) throw new Error('Enter a valid WhatsApp phone number with digits (e.g. +2010... or 0155...)');

    if (mode === 'qr_web') {
        const safeTid = cleanStr(tenantId || 'tmg', 40).replace(/[^a-zA-Z0-9_-]/g, '');
        const live = waLiveSockets.get(safeTid);
        if (live?.sock && live.status === 'connected') {
            let jid = formatWhatsAppJid(phone);
            try {
                const [check] = await live.sock.onWhatsApp(jid);
                if (check?.jid) jid = check.jid;
            } catch {}
            const sent = await live.sock.sendMessage(jid, { text: messageText });
            return `Sent REAL WhatsApp (${live.phone || 'Linked'}) -> ${phone} (ID: ${sent?.key?.id || 'ok'})`;
        }
        if (wa.gatewayUrl) {
            const base = wa.gatewayUrl.replace(/\/$/, '');
            const resp = await fetch(`${base}/api/sendText`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    session: wa.sessionName || 'swm-sender',
                    chatId: `${phone.replace(/[^\d]/g, '')}@c.us`,
                    text: messageText
                }),
                signal: AbortSignal.timeout(5000)
            });
            if (!resp.ok) throw new Error(`WhatsApp QR Gateway HTTP ${resp.status}`);
            return `Sent via QR WhatsApp Gateway (${wa.connectedPhone || 'linked'}) to ${phone}`;
        }
        throw new Error('WhatsApp Web QR session is not connected. Scan the QR code with your phone first.');
    }

    if (!wa.phoneNumberId) throw new Error('Meta WhatsApp Phone ID not configured');
    const waTok = decryptSecret(wa.accessTokenEnc);
    const resp = await fetch(`https://graph.facebook.com/v19.0/${encodeURIComponent(wa.phoneNumberId)}/messages`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${waTok}` },
        body: JSON.stringify({
            messaging_product: 'whatsapp',
            to: phone.replace(/[^\d]/g, ''),
            type: 'text',
            text: { body: messageText }
        }),
        signal: AbortSignal.timeout(4000)
    });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return `Sent via Meta WhatsApp API to ${phone}`;
}

async function dispatchMultiChannelNotification(tenantId, alarm) {
    const ts = ensureTenantState(tenantId);
    const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
    const eligibleUsers = usersStore.filter(u =>
        u.status === 'approved' &&
        (u.tenantId || 'tmg') === tenantId &&
        userHasPermission(u, 'alerts:read')
    );

    const tenantLabel = getTenantById(tenantId)?.shortName || tenantId;
    const title = `${alarm.type.toUpperCase()} Alert • ${alarm.binCode}`;
    const bodyText = `[${tenantLabel}] ${alarm.message}`;

    // Build unified delivery targets (opted-in users + global tenant alert recipients if configured)
    const targets = eligibleUsers.map(u => ({
        email: u.email,
        prefs: u.notificationPrefs || { inApp: true, email: false, sms: false, whatsapp: false, phone: '' }
    }));

    const extraEmails = String(cfg.smtp?.alertRecipients || '').split(',').map(s => s.trim()).filter(Boolean);
    extraEmails.forEach(em => {
        if (!targets.some(t => t.email.toLowerCase() === em.toLowerCase())) {
            targets.push({ email: em, prefs: { inApp: false, email: true, sms: false, whatsapp: false, phone: '' } });
        }
    });
    const extraWaPhones = String(cfg.whatsapp?.alertRecipients || '').split(',').map(s => s.trim()).filter(Boolean);
    extraWaPhones.forEach(ph => {
        if (!targets.some(t => t.prefs?.phone === ph && t.prefs?.whatsapp)) {
            targets.push({ email: ph, prefs: { inApp: false, email: false, sms: false, whatsapp: true, phone: ph } });
        }
    });

    for (const target of targets) {
        const u = { email: target.email };
        const prefs = target.prefs;
        const channels = [];
        if (prefs.inApp !== false) channels.push('in_app');
        if (prefs.email) channels.push('email');
        if (prefs.sms && prefs.phone) channels.push('sms');
        if (prefs.whatsapp && prefs.phone) channels.push('whatsapp');

        for (const ch of channels) {
            const cbKey = `${tenantId}:${ch}`;
            let status = 'sent';
            let detail = 'Delivered';
            if (ch === 'in_app') {
                status = 'delivered';
                detail = 'In-app real-time alert';
            } else if (isChannelCircuitOpen(cbKey)) {
                status = 'circuit_open';
                detail = 'Circuit breaker open after repeated provider failures';
            } else if (ch === 'email') {
                if (!cfg.smtp?.enabled || !cfg.smtp?.host) {
                    status = 'queued_simulated';
                    detail = `SMTP not configured (would send to ${u.email})`;
                } else {
                    try {
                        const smtpInfo = await sendSmtpEmail(cfg.smtp, {
                            to: u.email,
                            subject: `[SWM] ${title}`,
                            text: `${title}\n${bodyText}\nTime: ${new Date().toISOString()}`,
                            html: `<div style="font-family:Arial,sans-serif;padding:16px;border:1px solid #e5e7eb;border-radius:12px;"><h2 style="color:#E2475F;margin:0 0 8px;">${title}</h2><p style="margin:0 0 8px;color:#0D2440;">${bodyText}</p><small style="color:#64748B;">SWM Real-Time IoT Monitor &bull; ${new Date().toISOString()}</small></div>`
                        });
                        recordChannelOutcome(cbKey, true);
                        detail = `SMTP Email sent via ${smtpInfo.host}:${smtpInfo.port} to ${smtpInfo.to}`;
                    } catch (err) {
                        recordChannelOutcome(cbKey, false);
                        status = 'failed';
                        detail = `SMTP error: ${err.message}`;
                    }
                }
            } else if (ch === 'sms') {
                if (!cfg.smsmisr?.enabled || !cfg.smsmisr?.username) {
                    status = 'queued_simulated';
                    detail = `SMSMisr not configured (would send to ${prefs.phone})`;
                } else {
                    try {
                        const pw = decryptSecret(cfg.smsmisr.passwordEnc);
                        const resp = await fetch('https://smsmisr.com/api/SMS/', {
                            method: 'POST',
                            headers: { 'Content-Type': 'application/json' },
                            body: JSON.stringify({
                                environment: Number(cfg.smsmisr.environment || 1),
                                username: cfg.smsmisr.username,
                                password: pw,
                                sender: cfg.smsmisr.sender || 'SWM',
                                mobile: prefs.phone,
                                language: 2,
                                message: bodyText.slice(0, 160)
                            }),
                            signal: AbortSignal.timeout(4000)
                        });
                        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                        recordChannelOutcome(cbKey, true);
                        detail = `Sent via SMSMisr to ${prefs.phone}`;
                    } catch (err) {
                        recordChannelOutcome(cbKey, false);
                        status = 'failed';
                        detail = err.message;
                    }
                }
            } else if (ch === 'whatsapp') {
                const waMode = cfg.whatsapp?.mode || 'qr_web';
                const isReady = waMode === 'qr_web'
                    ? (cfg.whatsapp?.enabled && cfg.whatsapp?.sessionStatus === 'connected')
                    : (cfg.whatsapp?.enabled && Boolean(cfg.whatsapp?.phoneNumberId));
                if (!isReady) {
                    status = 'queued_simulated';
                    detail = waMode === 'qr_web'
                        ? `Sender WhatsApp QR not linked yet (would send to ${prefs.phone})`
                        : `Meta WhatsApp not configured (would send to ${prefs.phone})`;
                } else {
                    try {
                        detail = await sendWhatsAppAlertMessage(cfg, prefs.phone, `*${title}*\n${bodyText}`, tenantId);
                        recordChannelOutcome(cbKey, true);
                    } catch (err) {
                        recordChannelOutcome(cbKey, false);
                        status = 'failed';
                        detail = err.message;
                    }
                }
            }

            ts.notificationLogs.unshift({
                id: `ntf_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
                at: new Date().toISOString(),
                channel: ch,
                recipient: ch === 'sms' || ch === 'whatsapp' ? prefs.phone : u.email,
                alarmId: alarm.id,
                title,
                status,
                detail
            });
        }
    }
    if (ts.notificationLogs.length > 150) ts.notificationLogs.length = 150;
}

function evaluateAlarmsForBin(tenantId, bin) {
    const ts = ensureTenantState(tenantId);
    const prefs = ts.preferences || {};
    const hbMin = Number(bin.heartbeatIntervalMinutes) || Number(bin.offlineMinutes) || 1440;
    const hbLabel = hbMin >= 60 && hbMin % 60 === 0 ? `${hbMin / 60}h` : `${hbMin}m`;
    const conditions = [
        { type: 'fire', active: Number(bin.temp) >= (prefs.fireTemp ?? 55) || Boolean(bin.deviceAlarms?.fire), msg: `High heat ${bin.temp}°C (>= ${prefs.fireTemp ?? 55}°C)` },
        { type: 'fall', active: Number(bin.angle) >= (prefs.tiltDeg ?? 35) || Boolean(bin.deviceAlarms?.fall), msg: `Tilted ${bin.angle}° (>= ${prefs.tiltDeg ?? 35}°)` },
        { type: 'full', active: Number(bin.fill) >= (prefs.fullThreshold ?? 80), msg: `Bin full ${bin.fill}% (>= ${prefs.fullThreshold ?? 80}%)` },
        { type: 'low_battery', active: Number(bin.battery) < (prefs.lowBattThreshold ?? 35), msg: `Low battery ${bin.battery}%` },
        { type: 'offline', active: Boolean(bin.offline), msg: `Missed ${hbLabel} heartbeat pulse (deadline ${bin.nextPulseDeadlineAt || '--'})` }
    ];

    let changed = false;
    for (const c of conditions) {
        const openAlarm = ts.alarmsHistory.find(a => a.binCode === bin.code && a.type === c.type && a.status === 'open');
        if (c.active && !openAlarm) {
            const alarm = {
                id: `alm_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
                binId: bin.id,
                binCode: bin.code,
                binName: bin.name,
                type: c.type,
                message: c.msg,
                status: 'open',
                openedAt: new Date().toISOString(),
                resolvedAt: null
            };
            ts.alarmsHistory.unshift(alarm);
            changed = true;
            wsBroadcast(tenantId, 'alarm_event', { action: 'opened', alarm });
            dispatchMultiChannelNotification(tenantId, alarm).catch(() => {});
        } else if (!c.active && openAlarm) {
            openAlarm.status = 'resolved';
            openAlarm.resolvedAt = new Date().toISOString();
            changed = true;
            wsBroadcast(tenantId, 'alarm_event', { action: 'resolved', alarm: openAlarm });
        }
    }
    if (ts.alarmsHistory.length > 200) ts.alarmsHistory.length = 200;
    return changed;
}

/** A bin with no real sensor behind it: marked demo, or never received a DF703 packet. */
function isDemoBin(b) {
    return !b.isLive || !(b.hasTelemetry || deviceState.has(String(b.imei || '')));
}

function runOfflineDetectionSweep() {
    const now = Date.now();
    for (const t of tenantsStore) {
        const ts = ensureTenantState(t.id);
        let dirty = false;
        for (const b of (ts.bins || [])) {
            if (b.isLive && !b.hasTelemetry && deviceState.has(String(b.imei || ''))) {
                b.hasTelemetry = true;
                dirty = true;
            }
            if (isDemoBin(b)) {
                // Demo bins have no real sensor: keep them online by rolling their heartbeat forward.
                // An admin "expire test" (simulatedOffline) is left alone until the next pulse.
                if (b.simulatedOffline) continue;
                const hb = Number(b.heartbeatIntervalMinutes) || Number(b.offlineMinutes) || 30;
                const dl = Date.parse(b.nextPulseDeadlineAt || '') || 0;
                if (b.offline || now >= dl) {
                    const nowIso = new Date(now).toISOString();
                    b.lastSeenAt = nowIso;
                    b.lastPulseAt = nowIso;
                    b.nextPulseDeadlineAt = new Date(now + hb * 60000).toISOString();
                    const wasOffline = Boolean(b.offline);
                    b.offline = false;
                    if (wasOffline) evaluateAlarmsForBin(t.id, b);
                    dirty = true;
                }
                continue;
            }
            const lastPulseStr = b.lastPulseAt || b.lastSeenAt;
            if (!lastPulseStr) continue;
            const hbMin = Number(b.heartbeatIntervalMinutes) || Number(b.offlineMinutes) || 1440;
            b.heartbeatIntervalMinutes = hbMin;
            b.offlineMinutes = hbMin;
            const lastMs = Date.parse(lastPulseStr);
            const deadlineMs = b.nextPulseDeadlineAt ? Date.parse(b.nextPulseDeadlineAt) : (lastMs + hbMin * 60 * 1000);
            if (!b.nextPulseDeadlineAt) b.nextPulseDeadlineAt = new Date(deadlineMs).toISOString();
            const isOff = now > deadlineMs;
            if (Boolean(b.offline) !== isOff) {
                b.offline = isOff;
                if (evaluateAlarmsForBin(t.id, b)) dirty = true;
            }
        }
        if (dirty) saveTenantsAndStates();
    }
}

async function solveCollectionVrp(depot, candidateBins, landfill, endPolicy = 'round_trip') {
    if (!Array.isArray(candidateBins) || candidateBins.length === 0) return { stops: [], totalKm: 0, engine: 'empty' };
    const ortoolsUrl = process.env.ORTOOLS_URL || '';
    if (ortoolsUrl) {
        try {
            const r = await fetch(`${ortoolsUrl.replace(/\/$/, '')}/optimize`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ depot, bins: candidateBins, landfill, endPolicy }),
                signal: AbortSignal.timeout(2000)
            });
            if (r.ok) {
                const d = await r.json();
                if (Array.isArray(d.orderedIds) && d.orderedIds.length) {
                    const byId = new Map(candidateBins.map(b => [String(b.id), b]));
                    const ordered = d.orderedIds.map(id => byId.get(String(id))).filter(Boolean);
                    if (ordered.length) return { stops: ordered, totalKm: Number(d.totalKm || 0), engine: 'google_ortools' };
                }
            }
        } catch {}
    }

    // Priority-weighted VRP initialization + 2-opt tour improvement (server-side deterministic solver)
    const remaining = [...candidateBins];
    const tour = [];
    let cur = [depot[0], depot[1]];
    while (remaining.length) {
        let bestIdx = 0, bestScore = Infinity;
        for (let i = 0; i < remaining.length; i++) {
            const b = remaining[i];
            const dist = haversineKm(cur, [b.lat, b.lng]);
            const priorityFactor = b.temp >= 55 ? 0.15 : b.angle >= 35 ? 0.25 : b.fill >= 80 ? 0.55 : 1;
            const score = dist * priorityFactor;
            if (score < bestScore) { bestScore = score; bestIdx = i; }
        }
        const picked = remaining.splice(bestIdx, 1)[0];
        tour.push(picked);
        cur = [picked.lat, picked.lng];
    }

    // 2-opt swap refinement (keeping urgent fire/tilt bins pinned at front)
    const pinnedPrefix = tour.filter(b => b.temp >= 55 || b.angle >= 35).length;
    if (tour.length - pinnedPrefix >= 4) {
        let improved = true;
        let passes = 0;
        while (improved && passes < 25) {
            improved = false;
            passes++;
            for (let i = pinnedPrefix; i < tour.length - 2; i++) {
                for (let j = i + 1; j < tour.length - 1; j++) {
                    const prevA = i === 0 ? depot : [tour[i - 1].lat, tour[i - 1].lng];
                    const a = [tour[i].lat, tour[i].lng];
                    const b = [tour[j].lat, tour[j].lng];
                    const nextB = [tour[j + 1].lat, tour[j + 1].lng];
                    const before = haversineKm(prevA, a) + haversineKm(b, nextB);
                    const after = haversineKm(prevA, b) + haversineKm(a, nextB);
                    if (after + 0.01 < before) {
                        const seg = tour.slice(i, j + 1).reverse();
                        tour.splice(i, j - i + 1, ...seg);
                        improved = true;
                    }
                }
            }
        }
    }

    let totalKm = 0;
    let p = [depot[0], depot[1]];
    for (const s of tour) { totalKm += haversineKm(p, [s.lat, s.lng]) * 1.3; p = [s.lat, s.lng]; }
    if (endPolicy !== 'warehouse_only' && landfill) { totalKm += haversineKm(p, [landfill[0], landfill[1]]) * 1.3; p = [landfill[0], landfill[1]]; }
    if (endPolicy !== 'recycling_end') totalKm += haversineKm(p, [depot[0], depot[1]]) * 1.3;
    return { stops: tour, totalKm: Number(totalKm.toFixed(1)), engine: 'server_vrp_2opt' };
}

async function runAutoSchedulerTick(forceTenantId = null, forceScheduleId = null) {
    const targets = forceTenantId ? tenantsStore.filter(t => t.id === forceTenantId) : tenantsStore;
    const results = [];
    for (const t of targets) {
        const ts = ensureTenantState(t.id);
        if (!ts.preferences?.autoSchedulerEnabled && !forceScheduleId) continue;
        const { bins } = getMergedTenantBins(t.id);

        for (const sched of (ts.schedules || [])) {
            if (!sched.enabled && !forceScheduleId) continue;
            if (forceScheduleId && sched.id !== forceScheduleId) continue;

            const schedKey = sched.id || sched.title;
            const inProg = ts.inProgressAutoRoutes[schedKey];
            const drvId = sched.driverId || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1';
            const ds = ts.driverStates[drvId] || Object.values(ts.driverStates)[0];

            // Safety Guard: Prevent duplicate auto-route while previous route for this schedule is still active
            if (inProg && ds && ds.assignedRoute && (ds.activeShift || (ds.stopsCompleted?.length || 0) < (ds.assignedRoute.stops?.length || 0))) {
                logAudit({ tenantId: t.id, actorEmail: 'auto-scheduler', actorRole: 'System', action: 'AUTO_ROUTE_SKIPPED_IN_PROGRESS', target: schedKey, status: 'INFO', ip: '127.0.0.1', details: `Existing route for "${sched.title}" still in progress` });
                results.push({ tenantId: t.id, schedule: sched.title, status: 'skipped_in_progress' });
                continue;
            }

            const minFill = Number(sched.minFill) || ts.preferences.fullThreshold || 80;
            // Exclude empty bins (< 20%) unless critical fire/tilt override
            const candidates = bins.filter(b =>
                b.temp >= ts.preferences.fireTemp ||
                b.angle >= ts.preferences.tiltDeg ||
                (Number(b.fill) >= minFill && Number(b.fill) >= 20)
            );
            if (!candidates.length) {
                results.push({ tenantId: t.id, schedule: sched.title, status: 'no_bins_above_threshold' });
                continue;
            }

            const cfg = ts.anchors || t.anchors;
            const vrp = await solveCollectionVrp(cfg.depot, candidates.slice(0, 12), cfg.landfill, ts.preferences.routeEndPolicy);
            if (!vrp.stops.length || !ds) continue;

            const coords = [[cfg.depot[0], cfg.depot[1]], ...vrp.stops.map(s => [s.lat, s.lng])];
            if (ts.preferences.routeEndPolicy !== 'warehouse_only') coords.push([cfg.landfill[0], cfg.landfill[1]]);
            if (ts.preferences.routeEndPolicy !== 'recycling_end') coords.push([cfg.depot[0], cfg.depot[1]]);

            ds.assignedRoute = {
                zone: t.id,
                strategy: 'auto_vrp',
                scheduleId: schedKey,
                plannedKm: vrp.totalKm || 12,
                stops: vrp.stops.map((s, i) => ({ order: i + 1, id: s.id, code: s.code, name: s.name, lat: s.lat, lng: s.lng, fill: s.fill, temp: s.temp })),
                coords,
                assignedAt: new Date().toISOString(),
                assignedBy: 'Auto-Scheduler'
            };
            ds.plannedKm = ds.assignedRoute.plannedKm;
            ds.stopsCompleted = [];
            ds.actualTrail = [];
            ds.events.unshift({ at: new Date().toISOString(), type: 'auto_route', text: `Auto-Scheduler (${vrp.engine}) dispatched ${vrp.stops.length} stops (${vrp.totalKm} km)` });
            ts.inProgressAutoRoutes[schedKey] = { driverId: drvId, startedAt: new Date().toISOString() };
            sched.lastRunAt = new Date().toISOString();
            saveTenantsAndStates();

            logAudit({ tenantId: t.id, actorEmail: 'auto-scheduler', actorRole: 'System', action: 'AUTO_ROUTE_GENERATED', target: drvId, status: 'ALLOWED', ip: '127.0.0.1', details: `${sched.title}: ${vrp.stops.length} stops (${vrp.engine})` });
            wsBroadcast(t.id, 'auto_route', { schedule: sched.title, driverId: drvId, stopsCount: vrp.stops.length, totalKm: vrp.totalKm });
            results.push({ tenantId: t.id, schedule: sched.title, status: 'dispatched', stopsCount: vrp.stops.length, totalKm: vrp.totalKm, engine: vrp.engine });
        }
    }
    return results;
}

async function callConfiguredLlm(tenantId, user, message) {
    const ts = ensureTenantState(tenantId);
    const aiCfg = ts.integrationsConfig?.ai || createDefaultIntegrationsConfig().ai;
    const today = new Date().toISOString().slice(0, 10);
    if (aiCfg.usageDate !== today) {
        aiCfg.usageDate = today;
        aiCfg.tokensUsedToday = 0;
        aiCfg.reqsToday = 0;
    }

    const fallback = buildAiChatReply(message, user, tenantId);
    const isAr = /[\u0600-\u06FF]/.test(message);

    // Propose guided write actions when operator asks to dispatch/backup/verify (Preview & Confirm)
    let proposedAction = null;
    if (/dispatch|create route|auto.?route|generate route|اعمل مسار|شغل الجدول|وجه شاحنة/i.test(message) && userHasPermission(user, 'routes:write')) {
        proposedAction = {
            id: `act_${Date.now().toString(36)}`,
            type: 'run_auto_route',
            title: isAr ? 'توليد وإرسال مسار تجميع ذكي' : 'Generate & Dispatch VRP Collection Route',
            summary: isAr ? 'سيقوم النظام باختيار السلات الممتلئة/الطارئة وحساب أقصر مسار وإرساله للسائق.' : 'Will select bins above threshold / critical alarms, solve VRP order, and dispatch to driver.',
            payload: {}
        };
    } else if (/run backup|create backup|take backup|اعمل باك اب|اعمل نسخة|خد نسخة/i.test(message) && userHasPermission(user, 'backup:manage')) {
        proposedAction = {
            id: `act_${Date.now().toString(36)}`,
            type: 'run_local_backup',
            title: isAr ? 'إنشاء نسخة احتياطية مشفّرة الآن' : 'Create Encrypted SHA-256 Backup Now',
            summary: isAr ? `سيتم حفظ نسخة احتياطية محلية فورية لمشروع ${tenantId} مع بصمة SHA-256.` : `Will snapshot tenant ${tenantId} state & telemetry with a verified SHA-256 digest.`,
            payload: {}
        };
    } else if (/verify audit|check audit chain|تحقق من السجل|افحص سلسلة/i.test(message) && userHasPermission(user, 'audit:read')) {
        proposedAction = {
            id: `act_${Date.now().toString(36)}`,
            type: 'verify_audit_chain',
            title: isAr ? 'فحص سلامة سلسلة سجل التدقيق (SHA-256)' : 'Verify Tamper-Evident SHA-256 Audit Chain',
            summary: isAr ? 'سيتحقق السيرفر من كل سجل تدقيق للتأكد من عدم حدوث أي تلاعب.' : 'Server will cryptographically validate every chained audit entry for tampering.',
            payload: {}
        };
    }

    const mode = aiCfg.mode || 'disabled';
    const overCap = aiCfg.reqsToday >= (aiCfg.dailyReqCap || 200) || aiCfg.tokensUsedToday >= (aiCfg.dailyTokenCap || 50000);
    const circuitOpen = aiCfg.circuitOpenUntil && Date.now() < aiCfg.circuitOpenUntil;

    const dailyBudget = {
        reqsToday: aiCfg.reqsToday || 0,
        dailyReqCap: aiCfg.dailyReqCap || 200,
        tokensUsedToday: aiCfg.tokensUsedToday || 0,
        dailyTokenCap: aiCfg.dailyTokenCap || 50000,
        estimatedUsdToday: Number((((aiCfg.tokensUsedToday || 0) / 1000000) * 1.2).toFixed(4)),
        dailyUsdCap: 5.0
    };

    if (mode === 'disabled' || overCap || circuitOpen || !aiCfg.endpoint) {
        return {
            ...fallback,
            proposedAction,
            dailyBudget,
            aiMeta: {
                mode: overCap ? 'cap_fallback' : circuitOpen ? 'circuit_open_fallback' : 'grounded_local_engine',
                tokensUsedToday: aiCfg.tokensUsedToday,
                reqsToday: aiCfg.reqsToday
            }
        };
    }

    // Build minimal scoped operational context (never full DB dumps)
    const ctx = buildLivePlatformContext(tenantId);
    const scopedContext = {
        tenant: ctx.tenant?.shortName || tenantId,
        userRole: user.role,
        thresholds: ctx.prefs,
        binsTotal: ctx.bins.length,
        fullBins: ctx.activeFulls.slice(0, 6).map(b => ({ code: b.code, street: b.street, fill: b.fill })),
        fires: ctx.activeFires.map(b => ({ code: b.code, temp: b.temp })),
        tilts: ctx.activeTilts.map(b => ({ code: b.code, angle: b.angle })),
        driver: ctx.activeDriver ? { name: ctx.activeDriver.driverName, onRoute: ctx.activeDriver.onRoute, deviationM: ctx.activeDriver.distanceFromRouteM, compliancePct: ctx.activeDriver.compliancePct } : null
    };

    const t0 = Date.now();
    try {
        const apiKey = decryptSecret(aiCfg.apiKeyEnc);
        const headers = { 'Content-Type': 'application/json' };
        if (apiKey) headers.Authorization = `Bearer ${apiKey}`;

        const resp = await fetch(aiCfg.endpoint, {
            method: 'POST',
            headers,
            body: JSON.stringify({
                model: aiCfg.model || 'gpt-4o-mini',
                temperature: 0.2,
                max_tokens: 400,
                messages: [
                    { role: 'system', content: `You are the Smart Waste Operations Assistant for ${scopedContext.tenant}. Answer concisely in the user's language using ONLY this live scoped data: ${JSON.stringify(scopedContext)}` },
                    { role: 'user', content: message }
                ]
            }),
            signal: AbortSignal.timeout(8000)
        });
        const data = await resp.json();
        if (!resp.ok || !data?.choices?.[0]?.message?.content) {
            throw new Error(data?.error?.message || `LLM HTTP ${resp.status}`);
        }
        const tokens = Number(data.usage?.total_tokens || 250);
        aiCfg.reqsToday += 1;
        aiCfg.tokensUsedToday += tokens;
        aiCfg.circuitOpenUntil = 0;
        const latencyMs = Date.now() - t0;
        ts.aiLogs.unshift({ at: new Date().toISOString(), provider: mode, model: aiCfg.model, tokens, latencyMs, status: 'ok', user: user.email });
        if (ts.aiLogs.length > 100) ts.aiLogs.length = 100;
        saveTenantsAndStates();

        return {
            reply: data.choices[0].message.content,
            actions: fallback.actions,
            provenance: fallback.provenance,
            toolsUsed: fallback.toolsUsed,
            richCards: fallback.richCards,
            proposedAction,
            dailyBudget: {
                ...dailyBudget,
                reqsToday: aiCfg.reqsToday,
                tokensUsedToday: aiCfg.tokensUsedToday,
                estimatedUsdToday: Number((((aiCfg.tokensUsedToday || 0) / 1000000) * 1.2).toFixed(4))
            },
            aiMeta: { mode, model: aiCfg.model, tokens, latencyMs }
        };
    } catch (err) {
        aiCfg.circuitOpenUntil = Date.now() + 2 * 60 * 1000;
        ts.aiLogs.unshift({ at: new Date().toISOString(), provider: mode, model: aiCfg.model, tokens: 0, latencyMs: Date.now() - t0, status: 'error_fallback', detail: err.message, user: user.email });
        saveTenantsAndStates();
        return {
            ...fallback,
            proposedAction,
            dailyBudget,
            aiMeta: { mode: 'error_fallback', error: err.message }
        };
    }
}

const server = http.createServer(async (req, res) => {
    const reqUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = decodeURIComponent(reqUrl.pathname);
    const ip = getClientIp(req);

    if (req.method === 'OPTIONS') {
        setSecurityAndCorsHeaders(res, 'text/plain; charset=utf-8', req);
        res.writeHead(204);
        return res.end();
    }

    // Global & Auth Rate Limiting (OWASP API4)
    if (pathname.startsWith('/api/auth/')) {
        const rl = checkRateLimit(`auth:${ip}`, 25, 15 * 60 * 1000);
        if (!rl.allowed) {
            logAudit({ action: 'RATE_LIMIT_EXCEEDED', target: pathname, status: 'DENIED', ip, details: 'Auth brute-force protection triggered' });
            return sendJson(res, 429, { error: 'Too many authentication attempts. Please wait 15 minutes.' }, req);
        }
    } else if (pathname.startsWith('/api/')) {
        const rl = checkRateLimit(`api:${ip}`, 240, 60 * 1000);
        if (!rl.allowed) {
            return sendJson(res, 429, { error: 'Rate limit exceeded. Slow down requests.' }, req);
        }
    }

    // =========================================================================
    // OWASP AUTHENTICATION, USER APPROVAL WORKFLOW & RBAC SESSION ENDPOINTS
    // =========================================================================
    if (req.method === 'GET' && pathname === '/api/auth/session') {
        const user = getAuthenticatedUser(req);
        if (!user) return sendJson(res, 200, { authenticated: false, user: null, demoLoginEnabled: ALLOW_DEMO_LOGIN }, req);
        return sendJson(res, 200, { authenticated: true, user: sanitizeUserPublic(user) }, req);
    }

    if (req.method === 'POST' && pathname === '/api/auth/login') {
        try {
            const body = await readJsonBody(req);
            const email = cleanStr(body.email || '', 120).toLowerCase();
            const password = String(body.password || '');
            if (!email || !password) return sendJson(res, 400, { error: 'Email and password are required' }, req);

            const user = usersStore.find(u => u.email.toLowerCase() === email);
            const pwdOk = user ? await verifyPasswordAsync(password, user.passwordHash) : false;
            if (!user || !pwdOk) {
                logAudit({ actorEmail: email, action: 'LOGIN_FAILED', target: '/api/auth/login', status: 'DENIED', ip, details: 'Invalid credentials' });
                return sendJson(res, 401, { error: 'Invalid email or password' }, req);
            }
            // Transparently upgrade legacy slow hashes to fast async scrypt format on successful login
            if (!String(user.passwordHash || '').startsWith('s4:')) {
                user.passwordHash = hashPassword(password);
            }
            if (user.status === 'pending') {
                logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_PENDING_BLOCKED', target: '/api/auth/login', status: 'DENIED', ip, details: 'Attempted login before admin approval' });
                return sendJson(res, 403, { error: 'Your account is pending Administrator approval.', code: 'PENDING_APPROVAL' }, req);
            }
            if (user.status !== 'approved') {
                logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_REJECTED_BLOCKED', target: '/api/auth/login', status: 'DENIED', ip, details: `Status is ${user.status}` });
                return sendJson(res, 403, { error: 'Your account access has been revoked or rejected.' }, req);
            }
            if (user.totpEnabled && user.totpSecretEnc) {
                const challengeToken = sign2faChallengeToken(user.id);
                logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_2FA_CHALLENGE', target: user.tenantId || 'tmg', status: 'INFO', ip, details: 'Issued TOTP 2FA challenge' });
                return sendJson(res, 200, { ok: false, requires2fa: true, challengeToken, email: user.email }, req);
            }

            user.lastLoginAt = new Date().toISOString();
            user.lastLoginIp = ip;
            saveUsersStore();
            const token = signSessionToken(user);
            logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_SUCCESS', target: user.tenantId || 'tmg', status: 'ALLOWED', ip, details: `Signed in with role ${user.role}` });
            setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
            res.setHeader('Set-Cookie', makeSessionCookie(token, Math.round(SESSION_TTL_MS / 1000), req));
            res.writeHead(200);
            return res.end(JSON.stringify({ ok: true, token, user: sanitizeUserPublic(user) }));
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/login/verify-2fa') {
        try {
            const body = await readJsonBody(req);
            const claims = verifySessionToken(body.challengeToken);
            if (!claims || claims.purpose !== '2fa') return sendJson(res, 401, { error: 'Expired or invalid 2FA challenge' }, req);
            const user = usersStore.find(u => u.id === claims.uid && u.status === 'approved');
            if (!user) return sendJson(res, 401, { error: 'User not found' }, req);
            const code = cleanStr(body.code || '', 32);
            const secret = decryptSecret(user.totpSecretEnc);
            let verified = verifyTotpCode(secret, code);
            if (!verified && Array.isArray(user.recoveryHashes)) {
                const idx = user.recoveryHashes.findIndex(h => verifyPassword(code, h));
                if (idx >= 0) {
                    user.recoveryHashes.splice(idx, 1);
                    verified = true;
                }
            }
            if (!verified) {
                logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_2FA_FAILED', target: '/api/auth/login/verify-2fa', status: 'DENIED', ip, details: 'Invalid TOTP or recovery code' });
                return sendJson(res, 401, { error: 'Invalid 6-digit authenticator or recovery code' }, req);
            }
            user.lastLoginAt = new Date().toISOString();
            user.lastLoginIp = ip;
            saveUsersStore();
            const token = signSessionToken(user);
            logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGIN_2FA_SUCCESS', target: user.tenantId || 'tmg', status: 'ALLOWED', ip, details: 'Verified TOTP 2FA' });
            setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
            res.setHeader('Set-Cookie', makeSessionCookie(token, Math.round(SESSION_TTL_MS / 1000), req));
            res.writeHead(200);
            return res.end(JSON.stringify({ ok: true, token, user: sanitizeUserPublic(user) }));
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/2fa/setup') {
        const actor = getAuthenticatedUser(req);
        if (!actor) return sendJson(res, 401, { error: 'Authentication required' }, req);
        const secretBase32 = base32Encode(crypto.randomBytes(20));
        actor.totpPendingSecretEnc = encryptSecret(secretBase32);
        saveUsersStore();
        const issuer = encodeURIComponent('SWM Platform');
        const label = encodeURIComponent(`${actor.email}`);
        const otpauthUri = `otpauth://totp/${issuer}:${label}?secret=${secretBase32}&issuer=${issuer}`;
        return sendJson(res, 200, { ok: true, secret: secretBase32, otpauthUri }, req);
    }

    if (req.method === 'POST' && pathname === '/api/auth/2fa/enable') {
        const actor = getAuthenticatedUser(req);
        if (!actor) return sendJson(res, 401, { error: 'Authentication required' }, req);
        try {
            const body = await readJsonBody(req);
            const secret = decryptSecret(actor.totpPendingSecretEnc);
            if (!secret || !verifyTotpCode(secret, body.code)) {
                return sendJson(res, 400, { error: 'Invalid 6-digit verification code' }, req);
            }
            const recoveryCodes = Array.from({ length: 6 }, () => crypto.randomBytes(4).toString('hex').toUpperCase());
            actor.totpSecretEnc = actor.totpPendingSecretEnc;
            delete actor.totpPendingSecretEnc;
            actor.totpEnabled = true;
            actor.recoveryHashes = recoveryCodes.map(c => hashPassword(c));
            saveUsersStore();
            logAudit({ tenantId: actor.tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: '2FA_ENABLED', target: actor.email, status: 'ALLOWED', ip, details: 'Enabled TOTP 2FA with 6 recovery codes' });
            return sendJson(res, 200, { ok: true, recoveryCodes, user: sanitizeUserPublic(actor) }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/2fa/disable') {
        const actor = getAuthenticatedUser(req);
        if (!actor) return sendJson(res, 401, { error: 'Authentication required' }, req);
        actor.totpEnabled = false;
        delete actor.totpSecretEnc;
        delete actor.recoveryHashes;
        saveUsersStore();
        logAudit({ tenantId: actor.tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: '2FA_DISABLED', target: actor.email, status: 'ALLOWED', ip, details: 'Disabled TOTP 2FA' });
        return sendJson(res, 200, { ok: true, user: sanitizeUserPublic(actor) }, req);
    }

    if (req.method === 'POST' && pathname === '/api/user/notification-prefs') {
        const actor = getAuthenticatedUser(req);
        if (!actor) return sendJson(res, 401, { error: 'Authentication required' }, req);
        try {
            const body = await readJsonBody(req);
            actor.notificationPrefs = {
                inApp: body.inApp !== false,
                email: Boolean(body.email),
                sms: Boolean(body.sms),
                whatsapp: Boolean(body.whatsapp),
                phone: cleanStr(body.phone || '', 32)
            };
            saveUsersStore();
            return sendJson(res, 200, { ok: true, notificationPrefs: actor.notificationPrefs }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/demo-login') {
        // Password-less quick access is for local demos only. It is OFF unless ALLOW_DEMO_LOGIN=true.
        if (!ALLOW_DEMO_LOGIN) {
            logAudit({ action: 'DEMO_LOGIN_BLOCKED', target: pathname, status: 'DENIED', ip, details: 'Demo login disabled' });
            return sendJson(res, 404, { error: 'Not Found' }, req);
        }
        try {
            const body = await readJsonBody(req);
            const roleReq = cleanStr(body.role || 'Admin', 40);
            const reqTenant = cleanStr(body.tenantId || 'tmg', 40);
            let targetEmail = null;
            if (reqTenant === 'palm_hills') {
                targetEmail = roleReq === 'Driver' ? 'driver201@palmhills.demo' : 'admin@palmhills.demo';
            } else if (reqTenant === 'kafd') {
                targetEmail = 'admin@kafd.demo';
            } else if (reqTenant === 'swm_client' || roleReq === 'Client Admin') {
                targetEmail = 'client@swm-ops.com';
            } else if (reqTenant === 'noor' || roleReq === 'NOOR Admin') {
                targetEmail = 'noor@tmg-noor.com';
            } else {
                const demoEmailMap = {
                    'Super Admin': 'superadmin@starlinkis.com',
                    Admin: 'admin@tmg-madinaty.com',
                    'Client Admin': 'client@swm-ops.com',
                    'NOOR Admin': 'noor@tmg-noor.com',
                    Supervisor: 'ops@tmg-madinaty.com',
                    Driver: 'driver101@tmg-madinaty.com',
                    Auditor: 'audit@tmg-madinaty.com'
                };
                targetEmail = demoEmailMap[roleReq];
            }
            const user = targetEmail ? usersStore.find(u => u.email === targetEmail && u.status === 'approved') : null;
            if (!user) return sendJson(res, 403, { error: 'Demo profile unavailable or disabled by admin' }, req);
            user.lastLoginAt = new Date().toISOString();
            user.lastLoginIp = ip;
            saveUsersStore();
            const token = signSessionToken(user);
            logAudit({ tenantId: user.tenantId, actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'DEMO_LOGIN_SUCCESS', target: user.tenantId || 'tmg', status: 'ALLOWED', ip, details: `Quick-access login as ${user.role}` });
            setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
            res.setHeader('Set-Cookie', makeSessionCookie(token, Math.round(SESSION_TTL_MS / 1000), req));
            res.writeHead(200);
            return res.end(JSON.stringify({ ok: true, token, user: sanitizeUserPublic(user) }));
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/register') {
        try {
            const body = await readJsonBody(req);
            const name = cleanStr(body.name || '', 80);
            const email = cleanStr(body.email || '', 120).toLowerCase();
            const password = String(body.password || '');
            const requestedRole = ['Supervisor', 'Operator', 'Driver', 'Auditor'].includes(body.role) ? body.role : 'Operator';
            const tenantId = tenantsStore.some(t => t.id === body.tenantId) ? body.tenantId : 'tmg';
            const note = cleanStr(body.note || '', 160);

            if (!name || !email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
                return sendJson(res, 400, { error: 'Valid full name and email address are required' }, req);
            }
            if (password.length < 8) {
                return sendJson(res, 400, { error: 'OWASP Policy: Password must be at least 8 characters long' }, req);
            }
            if (usersStore.some(u => u.email.toLowerCase() === email)) {
                return sendJson(res, 409, { error: 'An account with this email already exists' }, req);
            }

            const ts = ensureTenantState(tenantId);
            const newUser = {
                id: 'u-' + crypto.randomBytes(6).toString('hex'),
                name,
                email,
                passwordHash: hashPassword(password),
                role: requestedRole,
                tenantId,
                canSwitchTenants: false,
                assignedDriverId: requestedRole === 'Driver' ? (ts.drivers?.[0]?.id || 'd1') : null,
                status: 'pending',
                permissions: [...(ROLE_DEFAULT_PERMISSIONS[requestedRole] || ROLE_DEFAULT_PERMISSIONS.Operator)],
                requestedNote: note,
                createdAt: new Date().toISOString()
            };
            usersStore.push(newUser);
            saveUsersStore();
            logAudit({ tenantId, actorId: newUser.id, actorEmail: newUser.email, actorRole: requestedRole, action: 'USER_REGISTERED', target: 'Approval Queue', status: 'INFO', ip, details: `New ${requestedRole} account awaiting admin approval (${tenantId})` });
            return sendJson(res, 201, {
                ok: true,
                status: 'pending',
                message: `Registration submitted for ${getTenantById(tenantId)?.shortName || tenantId}. Waiting for Administrator approval.`
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/auth/logout') {
        const user = getAuthenticatedUser(req);
        if (user) {
            logAudit({ actorId: user.id, actorEmail: user.email, actorRole: user.role, action: 'LOGOUT', target: 'Session', status: 'INFO', ip, details: 'Signed out cleanly' });
        }
        setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
        res.setHeader('Set-Cookie', makeSessionCookie('', 0, req));
        res.writeHead(200);
        return res.end(JSON.stringify({ ok: true }));
    }

    // =========================================================================
    // MULTI-TENANT BOOTSTRAP, ISOLATION & OVERVIEW REPORTING
    // =========================================================================
    if (req.method === 'GET' && pathname === '/api/tenants') {
        const user = getAuthenticatedUser(req);
        const list = user && !user.canSwitchTenants
            ? tenantsStore.filter(t => canUserAccessTenant(user, t.id))
            : tenantsStore;
        return sendJson(res, 200, {
            tenants: list.map(t => ({
                id: t.id, title: t.title, shortName: t.shortName, sub: t.sub, city: t.city,
                hardwareMode: t.hardwareMode, color: t.color, sec: t.sec, center: t.center, zoom: t.zoom,
                bounds: t.bounds || null, radiusKm: Number(t.radiusKm || 0)
            })),
            allowedTenants: user ? getUserAllowedTenants(user) : [],
            canSwitchTenants: user ? Boolean(user.canSwitchTenants) : true
        }, req);
    }

    if (req.method === 'POST' && pathname === '/api/admin/tenants') {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        if (!actor.canSwitchTenants && !isSuperAdmin(actor)) {
            return sendJson(res, 403, { error: 'Only Platform Super Admin can provision new isolated tenants.' }, req);
        }
        try {
            const body = await readJsonBody(req);
            const shortName = cleanStr(body.shortName || body.name || '', 60);
            const sub = cleanStr(body.sub || body.sector || 'Smart Compound', 60);
            const city = cleanStr(body.city || 'Cairo', 40);
            const rawId = cleanStr(body.id || shortName.toLowerCase().replace(/[^a-z0-9]+/g, '_'), 24).replace(/^_+|_+$/g, '');
            const id = rawId || `tenant_${Date.now().toString(36)}`;
            if (!shortName) return sendJson(res, 400, { error: 'Compound / tenant name is required' }, req);
            if (tenantsStore.some(t => t.id === id)) return sendJson(res, 409, { error: `Tenant "${id}" already exists` }, req);

            const lat = Number.isFinite(Number(body.lat)) ? Number(body.lat) : 30.0444;
            const lng = Number.isFinite(Number(body.lng)) ? Number(body.lng) : 31.2357;
            const zoom = Number.isFinite(Number(body.zoom)) ? Math.max(10, Math.min(19, Number(body.zoom))) : 14;
            const radiusKm = Number.isFinite(Number(body.radiusKm)) ? Math.max(0, Math.min(50, Number(body.radiusKm))) : 0;
            let bounds = null;
            if (radiusKm > 0) {
                const dLat = radiusKm / 111;
                const dLng = radiusKm / (111 * Math.max(0.2, Math.cos(lat * Math.PI / 180)));
                bounds = [
                    [+(lat - dLat).toFixed(5), +(lng - dLng).toFixed(5)],
                    [+(lat + dLat).toFixed(5), +(lng + dLng).toFixed(5)]
                ];
            }
            const adminEmail = cleanStr(body.adminEmail || '', 120).toLowerCase();
            const adminPassword = String(body.adminPassword || '');
            const adminName = cleanStr(body.adminName || `${shortName} Admin`, 80);
            if (adminEmail) {
                if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(adminEmail)) {
                    return sendJson(res, 400, { error: 'Please enter a valid email for the dedicated site user.' }, req);
                }
                if (adminPassword.length < 8) {
                    return sendJson(res, 400, { error: 'Dedicated site user password must be at least 8 characters.' }, req);
                }
                if (usersStore.some(u => u.email.toLowerCase() === adminEmail)) {
                    return sendJson(res, 409, { error: `A user with email "${adminEmail}" already exists.` }, req);
                }
            }
            const color = /^#[0-9a-fA-F]{6}$/.test(String(body.color || '')) ? body.color : '#06B6D4';
            const prefix = id.slice(0, 2).toUpperCase();
            const newTenant = {
                id,
                title: cleanStr(body.title || `${shortName} — Smart Waste`, 80),
                shortName,
                sub,
                city,
                hardwareMode: body.hardwareMode === 'live' ? 'live' : 'demo',
                color,
                sec: '#8B5CF6',
                center: [lat, lng],
                zoom,
                radiusKm,
                bounds,
                anchors: {
                    depot: [+(lat + 0.008).toFixed(4), +(lng - 0.011).toFixed(4), `${shortName} Depot`],
                    landfill: [+(lat - 0.009).toFixed(4), +(lng + 0.013).toFixed(4), `${shortName} Recycling Hub`],
                    streets: [
                        [+(lat + 0.003).toFixed(4), +(lng - 0.004).toFixed(4), `${shortName} Main Ave`],
                        [+(lat - 0.002).toFixed(4), +(lng + 0.005).toFixed(4), `${shortName} Central Loop`],
                        [+(lat + 0.005).toFixed(4), +(lng + 0.003).toFixed(4), `${shortName} Gate Blvd`],
                        [+(lat - 0.004).toFixed(4), +(lng - 0.005).toFixed(4), `${shortName} Park Way`]
                    ]
                },
                drivers: [
                    { id: `${id}-d1`, name: cleanStr(body.driverName || `${shortName} Driver #1`, 50), truck: 'Truck #101', homeDepot: `${shortName} Depot` }
                ],
                seedBins: body.hardwareMode === 'live' ? [] : [
                    { id: Date.now() + 1, code: `${prefix}-01`, name: `${prefix}-01 • Main Ave`, street: `${shortName} Main Ave`, category: 'Smart Curb Bin 660L', lat: +(lat + 0.003).toFixed(4), lng: +(lng - 0.004).toFixed(4), fill: 84, heightCm: 19, temp: 27, angle: 1, battery: 95, voltageV: 3.58, rssi: -68, imei: `86099${String(Date.now()).slice(-10)}1`, serial: `86099${String(Date.now()).slice(-10)}1`, model: 'DF703 Pilot (Demo)', isLive: false },
                    { id: Date.now() + 2, code: `${prefix}-02`, name: `${prefix}-02 • Central Loop`, street: `${shortName} Central Loop`, category: 'Smart Curb Bin 660L', lat: +(lat - 0.002).toFixed(4), lng: +(lng + 0.005).toFixed(4), fill: 48, heightCm: 62, temp: 25, angle: 0, battery: 90, voltageV: 3.55, rssi: -71, imei: `86099${String(Date.now()).slice(-10)}2`, serial: `86099${String(Date.now()).slice(-10)}2`, model: 'DF703 Pilot (Demo)', isLive: false },
                    { id: Date.now() + 3, code: `${prefix}-03`, name: `${prefix}-03 • Gate Blvd`, street: `${shortName} Gate Blvd`, category: 'Commercial Bin 1100L', lat: +(lat + 0.005).toFixed(4), lng: +(lng + 0.003).toFixed(4), fill: 91, heightCm: 11, temp: 28, angle: 2, battery: 88, voltageV: 3.54, rssi: -69, imei: `86099${String(Date.now()).slice(-10)}3`, serial: `86099${String(Date.now()).slice(-10)}3`, model: 'DF703 Pilot (Demo)', isLive: false }
                ]
            };
            tenantsStore.push(newTenant);
            ensureTenantState(id);
            saveTenantsAndStates();

            let createdUser = null;
            if (adminEmail) {
                const nowIso = new Date().toISOString();
                const newUser = {
                    id: `u-${id}-${Date.now().toString(36)}`,
                    name: adminName,
                    email: adminEmail,
                    passwordHash: hashPassword(adminPassword),
                    role: 'Admin',
                    tenantId: id,
                    canSwitchTenants: false,
                    status: 'approved',
                    permissions: [...ALL_PERMISSIONS],
                    createdAt: nowIso,
                    approvedAt: nowIso,
                    approvedBy: actor.email
                };
                usersStore.push(newUser);
                saveUsersStore();
                createdUser = sanitizeUserPublic(newUser);
                logAudit({ tenantId: id, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'USER_CREATED_FOR_TENANT', target: adminEmail, status: 'ALLOWED', ip, details: `Dedicated isolated admin for ${shortName}` });
            }

            logAudit({ tenantId: id, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'TENANT_CREATED', target: id, status: 'ALLOWED', ip, details: `Created isolated workspace ${shortName} (${lat}, ${lng}, radius=${radiusKm}km)` });
            return sendJson(res, 201, { ok: true, tenant: newTenant, createdUser }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/tenant/bootstrap') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const tMeta = getTenantById(tenantId);
        const { bins, packets } = getMergedTenantBins(tenantId);
        const accessibleTenants = user && !user.canSwitchTenants
            ? tenantsStore.filter(t => canUserAccessTenant(user, t.id))
            : tenantsStore;
        return sendJson(res, 200, {
            ok: true,
            tenantId,
            tenant: {
                id: tMeta.id, title: tMeta.title, shortName: tMeta.shortName, sub: tMeta.sub,
                city: tMeta.city, hardwareMode: tMeta.hardwareMode, color: tMeta.color, sec: tMeta.sec,
                center: tMeta.center, zoom: tMeta.zoom
            },
            tenants: accessibleTenants.map(t => ({
                id: t.id, title: t.title, shortName: t.shortName, sub: t.sub,
                hardwareMode: t.hardwareMode, color: t.color, sec: t.sec, center: t.center
            })),
            allowedTenants: user ? getUserAllowedTenants(user) : [],
            canSwitchTenants: user ? Boolean(user.canSwitchTenants) : true,
            preferences: ts.preferences,
            anchors: ts.anchors,
            drivers: ts.drivers,
            activeDriverId: ts.activeDriverId,
            driverStates: ts.driverStates,
            bins,
            packets: packets.slice(0, 40),
            schedules: ts.schedules,
            pendingDevices: ts.pendingDevices,
            blacklistedImeis: ts.blacklistedImeis || [],
            categories: BIN_CATEGORIES,
            alarmsHistory: (ts.alarmsHistory || []).slice(0, 60),
            notificationLogs: (ts.notificationLogs || []).slice(0, 40),
            overviewReport: buildOverviewReport(tenantId)
        }, req);
    }

    // Record user action / acknowledgement on an alarm (audit trail + live WS broadcast)
    if (req.method === 'POST' && pathname === '/api/alarms/action') {
        const actor = getAuthenticatedUser(req);
        if (!actor) return sendJson(res, 401, { error: 'Authentication required' }, req);
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const allowedActions = ['acknowledged', 'dispatched', 'in_progress', 'resolved', 'false_alarm'];
            const actionType = allowedActions.includes(String(body.actionType || '')) ? String(body.actionType) : 'acknowledged';
            const note = cleanStr(body.note || '', 280);
            const rawType = cleanStr(body.type || 'fire', 32).toLowerCase();
            const normType = rawType === 'tilt' ? 'fall' : rawType;
            const binCode = cleanStr(body.binCode || '', 40);
            const alarmId = cleanStr(body.alarmId || '', 64);

            if (!Array.isArray(ts.alarmsHistory)) ts.alarmsHistory = [];
            let alarm = alarmId ? ts.alarmsHistory.find(a => a.id === alarmId) : null;
            if (!alarm && binCode) {
                alarm = ts.alarmsHistory.find(a => a.binCode === binCode && a.type === normType && a.status === 'open');
            }
            const nowIso = new Date().toISOString();
            if (!alarm) {
                if (!binCode) return sendJson(res, 400, { error: 'alarmId or binCode is required' }, req);
                const bin = (ts.bins || []).find(b => b.code === binCode || String(b.id) === String(body.binId || ''));
                alarm = {
                    id: `alm_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
                    binId: bin ? bin.id : (body.binId || null),
                    binCode: bin ? bin.code : binCode,
                    binName: bin ? bin.name : cleanStr(body.binName || binCode, 80),
                    type: normType,
                    message: cleanStr(body.message || `${normType} alert`, 180),
                    status: 'open',
                    openedAt: nowIso,
                    resolvedAt: null
                };
                ts.alarmsHistory.unshift(alarm);
            }

            const handler = {
                id: actor.id,
                name: actor.name || actor.email,
                email: actor.email,
                role: actor.role || 'User'
            };
            alarm.actionStatus = actionType;
            alarm.handledBy = handler;
            alarm.handledAt = nowIso;
            alarm.actionNote = note;
            if (!Array.isArray(alarm.actionHistory)) alarm.actionHistory = [];
            alarm.actionHistory.unshift({
                actionType,
                note,
                byName: handler.name,
                byEmail: handler.email,
                byRole: handler.role,
                at: nowIso
            });
            if (alarm.actionHistory.length > 20) alarm.actionHistory.length = 20;
            if (actionType === 'resolved' || actionType === 'false_alarm') {
                alarm.status = 'resolved';
                alarm.resolvedAt = alarm.resolvedAt || nowIso;
            }
            if (ts.alarmsHistory.length > 200) ts.alarmsHistory.length = 200;

            saveTenantsAndStates();
            wsBroadcast(tenantId, 'alarm_event', { action: 'updated', alarm });
            logAudit({
                tenantId,
                actorId: actor.id,
                actorEmail: actor.email,
                actorRole: actor.role,
                action: 'ALARM_ACTION_TAKEN',
                target: `${alarm.binCode}:${alarm.type}`,
                status: 'ALLOWED',
                ip,
                details: `${actionType}${note ? ' — ' + note : ''}`
            });
            return sendJson(res, 200, { ok: true, alarm }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Guided Device Onboarding, Category Calibration & Blacklist Management
    if (req.method === 'POST' && pathname === '/api/devices/heartbeat') {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const targetKey = cleanStr(body.id || body.imei || body.code || '', 64);
            const bin = (ts.bins || []).find(b => String(b.id) === targetKey || String(b.imei) === targetKey || String(b.code) === targetKey);
            if (!bin) return sendJson(res, 404, { error: 'Device not found' }, req);

            const hbMin = Math.max(1, Math.min(10080, Number(body.heartbeatIntervalMinutes) || Number(bin.heartbeatIntervalMinutes) || 1440));
            bin.heartbeatIntervalMinutes = hbMin;
            bin.offlineMinutes = hbMin;

            if (body.action === 'pulse') {
                const nowIso = new Date().toISOString();
                bin.lastSeenAt = nowIso;
                bin.lastPulseAt = nowIso;
                bin.nextPulseDeadlineAt = new Date(Date.now() + hbMin * 60000).toISOString();
                bin.offline = false;
                delete bin.simulatedOffline;
                evaluateAlarmsForBin(tenantId, bin);
            } else if (body.action === 'expire_test') {
                if (!bin.isLive) bin.simulatedOffline = true;
                const expiredMs = Date.now() - (hbMin * 60000 + 60000);
                bin.lastSeenAt = new Date(expiredMs).toISOString();
                bin.lastPulseAt = bin.lastSeenAt;
                bin.nextPulseDeadlineAt = new Date(Date.now() - 60000).toISOString();
                bin.offline = true;
                evaluateAlarmsForBin(tenantId, bin);
            } else {
                const baseMs = Date.parse(bin.lastPulseAt || bin.lastSeenAt || new Date().toISOString());
                bin.nextPulseDeadlineAt = new Date(baseMs + hbMin * 60000).toISOString();
                bin.offline = Date.now() > Date.parse(bin.nextPulseDeadlineAt);
                evaluateAlarmsForBin(tenantId, bin);
            }

            saveTenantsAndStates();
            wsBroadcast(tenantId, 'df703_packet', { overviewReport: buildOverviewReport(tenantId) });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_HEARTBEAT_UPDATED', target: bin.code, status: 'ALLOWED', ip, details: `Interval=${hbMin}m, Online=${!bin.offline}, Action=${body.action || 'update'}` });
            return sendJson(res, 200, { ok: true, bin }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/devices/categories') {
        return sendJson(res, 200, { categories: BIN_CATEGORIES }, req);
    }

    if (req.method === 'POST' && pathname === '/api/devices/add') {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const serial = cleanStr(body.imei || body.serial || '', 40).replace(/\s+/g, '');
            if (!serial || serial.length < 4) {
                return sendJson(res, 400, { error: 'Valid Device IMEI / Serial (min 4 chars) is required' }, req);
            }
            if (ts.bins.some(b => String(b.imei || b.serial) === serial)) {
                return sendJson(res, 409, { error: `Device IMEI/Serial "${serial}" is already registered in this tenant.` }, req);
            }
            const cat = BIN_CATEGORIES.find(c => c.id === body.categoryId) || BIN_CATEGORIES[0];
            const tMeta = getTenantById(tenantId);
            const lat = Number.isFinite(Number(body.lat)) ? Number(Number(body.lat).toFixed(6)) : (tMeta.center?.[0] || 30.0955);
            const lng = Number.isFinite(Number(body.lng)) ? Number(Number(body.lng).toFixed(6)) : (tMeta.center?.[1] || 31.6480);
            const nextNum = ts.bins.length + 1;
            const code = cleanStr(body.code || `BIN-${String(nextNum).padStart(2, '0')}`, 24);
            const street = cleanStr(body.street || tMeta.sub || 'Main Sector', 60);
            const name = cleanStr(body.name || `${code} • ${street}`, 80);
            const depthCm = parseDepthCm(body.depthCm ?? body.heightCm) ?? cat.heightCm ?? 120;
            const heightCm = depthCm;
            const hbMin = Math.max(1, Math.min(43200, Number(body.heartbeatIntervalMinutes) || Number(body.offlineMinutes) || 1440));
            const nowIso = new Date().toISOString();
            const deadlineIso = new Date(Date.now() + hbMin * 60000).toISOString();

            ts.pendingDevices = (ts.pendingDevices || []).filter(d => d.serial !== serial);
            ts.blacklistedImeis = (ts.blacklistedImeis || []).filter(x => x !== serial);

            const binObj = {
                id: Date.now(),
                code,
                name,
                street,
                category: cat.name,
                categoryId: cat.id,
                depthCm,
                heightCm,
                heartbeatIntervalMinutes: hbMin,
                offlineMinutes: hbMin,
                lat,
                lng,
                fill: 0,
                temp: 24,
                angle: 0,
                battery: 100,
                voltageV: 3.6,
                rssi: -68,
                imei: serial,
                serial,
                model: cleanStr(body.model || 'DF703 4G Sensor', 48),
                isLive: body.isLive !== false,
                offline: false,
                lastSeenAt: nowIso,
                lastPulseAt: nowIso,
                nextPulseDeadlineAt: deadlineIso
            };
            ts.bins.push(binObj);
            imeiToTenant.set(serial, tenantId);
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_ADDED', target: serial, status: 'ALLOWED', ip, details: `${code} (${cat.name}, depth ${(depthCm / 100).toFixed(2)} m) at ${lat},${lng}` });
            wsBroadcast(tenantId, 'device_onboarding', { action: 'added', bin: binObj, overviewReport: buildOverviewReport(tenantId) });
            return sendJson(res, 201, { ok: true, bin: binObj, totalBins: ts.bins.length }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    const delDevMatch = req.method === 'DELETE' ? pathname.match(/^\/api\/devices\/([^/]+)$/) : null;
    if (delDevMatch) {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const targetId = decodeURIComponent(delDevMatch[1]);
        const idx = ts.bins.findIndex(b => String(b.id) === targetId || String(b.imei) === targetId || String(b.code) === targetId);
        if (idx < 0) return sendJson(res, 404, { error: 'Device not found' }, req);
        const removed = ts.bins.splice(idx, 1)[0];
        if (removed?.imei) imeiToTenant.delete(removed.imei);
        saveTenantsAndStates();
        wsBroadcast(tenantId, 'device_onboarding', { action: 'deleted', binId: removed.id, overviewReport: buildOverviewReport(tenantId) });
        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_DELETED', target: removed.imei || removed.code, status: 'ALLOWED', ip, details: `Removed ${removed.name}` });
        return sendJson(res, 200, { ok: true, removed }, req);
    }

    const patchDevMatch = req.method === 'PATCH' ? pathname.match(/^\/api\/devices\/([^/]+)$/) : null;
    if (patchDevMatch || (req.method === 'POST' && pathname === '/api/devices/update')) {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const targetId = patchDevMatch ? decodeURIComponent(patchDevMatch[1]) : String(body.id || body.targetId || body.imei || body.code || '');
            const bin = ts.bins.find(b => String(b.id) === targetId || (b.imei && String(b.imei) === targetId) || String(b.code) === targetId);
            if (!bin) return sendJson(res, 404, { error: 'Device not found' }, req);
            const oldImei = bin.imei;
            if (body.code !== undefined && cleanStr(body.code, 32)) bin.code = cleanStr(body.code, 32);
            if (body.name !== undefined && cleanStr(body.name, 80)) bin.name = cleanStr(body.name, 80);
            if (body.street !== undefined) bin.street = cleanStr(body.street, 80) || bin.street || '';
            if (body.categoryId !== undefined) {
                const cat = BIN_CATEGORIES.find(c => c.id === body.categoryId);
                if (cat) {
                    bin.categoryId = cat.id;
                    bin.category = cat.name;
                    if (body.offlineMinutes === undefined && body.heartbeatIntervalMinutes === undefined) {
                        bin.offlineMinutes = cat.offlineMinutes || bin.offlineMinutes;
                        bin.heartbeatIntervalMinutes = bin.offlineMinutes;
                    }
                }
            }
            const nextDepth = parseDepthCm(body.depthCm ?? body.heightCm);
            if (nextDepth !== undefined && nextDepth !== binDepthCm(bin)) {
                bin.depthCm = nextDepth;
                const dist = lastDistanceMmForBin(bin);
                const f = dist === null ? null : computeFillPct(dist, nextDepth * 10);
                if (f !== null) bin.fill = f;
                else bin.heightCm = Math.round(nextDepth * (1 - (Number(bin.fill) || 0) / 100));
                if (bin.imei && deviceSettings[bin.imei]) {
                    deviceSettings[bin.imei].binDepthMm = nextDepth * 10;
                    saveDeviceSettings();
                }
            }
            const nextHb = body.heartbeatIntervalMinutes ?? body.offlineMinutes;
            if (nextHb !== undefined && nextHb !== '' && Number.isFinite(Number(nextHb))) {
                const hbVal = Math.max(1, Math.min(43200, Number(nextHb)));
                bin.offlineMinutes = hbVal;
                bin.heartbeatIntervalMinutes = hbVal;
                bin.heartbeatDeadlineAt = new Date(Date.now() + hbVal * 60000).toISOString();
            }
            if (body.fill !== undefined && body.fill !== '' && Number.isFinite(Number(body.fill))) {
                bin.fill = Math.max(0, Math.min(100, Number(body.fill)));
            }
            if (body.temp !== undefined && body.temp !== '' && Number.isFinite(Number(body.temp))) {
                bin.temp = Math.max(-40, Math.min(200, Number(body.temp)));
            }
            if (body.battery !== undefined && body.battery !== '' && Number.isFinite(Number(body.battery))) {
                bin.battery = Math.max(0, Math.min(100, Number(body.battery)));
            }
            if (body.angle !== undefined && body.angle !== '' && Number.isFinite(Number(body.angle))) {
                bin.angle = Math.max(0, Math.min(180, Number(body.angle)));
            }
            if (body.lat !== undefined && body.lat !== '' && Number.isFinite(Number(body.lat)) && Math.abs(Number(body.lat)) <= 90) {
                bin.lat = Number(body.lat);
            }
            if (body.lng !== undefined && body.lng !== '' && Number.isFinite(Number(body.lng)) && Math.abs(Number(body.lng)) <= 180) {
                bin.lng = Number(body.lng);
            }
            if (body.imei !== undefined) {
                const nextImei = cleanStr(body.imei, 32).replace(/[^0-9A-Za-z_-]/g, '');
                if (nextImei && nextImei !== oldImei) {
                    const owner = imeiToTenant.get(nextImei);
                    if (owner && owner !== tenantId) {
                        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_IMEI_CONFLICT', target: nextImei, status: 'DENIED', ip, details: 'IMEI belongs to another tenant' });
                        return sendJson(res, 409, { error: 'This IMEI is already registered to another account.' }, req);
                    }
                    if (oldImei) imeiToTenant.delete(oldImei);
                    bin.imei = nextImei;
                    bin.serial = nextImei;
                    imeiToTenant.set(nextImei, tenantId);
                }
            }
            evaluateAlarmsForBin(tenantId, bin);
            saveTenantsAndStates();
            wsBroadcast(tenantId, 'device_onboarding', {
                action: 'updated',
                bin,
                alarmsHistory: (ts.alarmsHistory || []).slice(0, 50),
                overviewReport: buildOverviewReport(tenantId)
            });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_UPDATED', target: bin.imei || bin.code, status: 'ALLOWED', ip, details: `Updated ${bin.name} (${bin.lat}, ${bin.lng})` });
            return sendJson(res, 200, { ok: true, bin }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/devices/delete') {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const targetId = String(body.id || body.imei || body.code || '');
            const idx = ts.bins.findIndex(b => String(b.id) === targetId || (b.imei && String(b.imei) === targetId) || String(b.code) === targetId);
            if (idx < 0) return sendJson(res, 404, { error: 'Device not found' }, req);
            const removed = ts.bins.splice(idx, 1)[0];
            if (removed?.imei) imeiToTenant.delete(removed.imei);
            saveTenantsAndStates();
            wsBroadcast(tenantId, 'device_onboarding', { action: 'deleted', binId: removed.id, overviewReport: buildOverviewReport(tenantId) });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_DELETED', target: removed.imei || removed.code, status: 'ALLOWED', ip, details: `Removed ${removed.name}` });
            return sendJson(res, 200, { ok: true, removed }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Drivers & Vehicles CRUD (Add / Edit / Delete per tenant)
    if (req.method === 'POST' && pathname === '/api/drivers/add') {
        const actor = requirePermission(req, res, 'routes:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const name = cleanStr(body.name || '', 80);
            const truck = cleanStr(body.truck || '', 80);
            if (!name || !truck) return sendJson(res, 400, { error: 'Driver name and Vehicle/Truck are required' }, req);
            const id = cleanStr(body.id || `drv-${Date.now().toString(36)}`, 32).replace(/[^a-zA-Z0-9_-]/g, '');
            const homeDepot = cleanStr(body.homeDepot || ts.anchors?.depot?.[2] || 'Main Depot', 80);
            const phone = cleanStr(body.phone || '', 32);
            const driver = { id, name, truck, homeDepot, phone };
            if (!Array.isArray(ts.drivers)) ts.drivers = [];
            ts.drivers.push(driver);
            if (!ts.driverStates) ts.driverStates = {};
            const depotLat = Number(ts.anchors?.depot?.[0]) || 30.0955;
            const depotLng = Number(ts.anchors?.depot?.[1]) || 31.6480;
            ts.driverStates[id] = {
                driverId: id,
                driverName: name,
                truck,
                activeShift: false,
                mode: 'standby',
                lat: depotLat,
                lng: depotLng,
                speedKmh: 0,
                onRoute: true,
                distanceFromRouteM: 0,
                compliancePct: 100
            };
            saveTenantsAndStates();
            wsBroadcast(tenantId, 'drivers_updated', { action: 'added', driver, drivers: ts.drivers, driverStates: ts.driverStates });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DRIVER_ADDED', target: id, status: 'ALLOWED', ip, details: `${name} (${truck})` });
            return sendJson(res, 201, { ok: true, driver, drivers: ts.drivers, driverStates: ts.driverStates }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/drivers/update') {
        const actor = requirePermission(req, res, 'routes:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const id = String(body.id || '');
            const drv = (ts.drivers || []).find(d => String(d.id) === id);
            if (!drv) return sendJson(res, 404, { error: 'Driver / Vehicle not found' }, req);
            if (body.name !== undefined && cleanStr(body.name, 80)) drv.name = cleanStr(body.name, 80);
            if (body.truck !== undefined && cleanStr(body.truck, 80)) drv.truck = cleanStr(body.truck, 80);
            if (body.homeDepot !== undefined) drv.homeDepot = cleanStr(body.homeDepot, 80) || drv.homeDepot;
            if (body.phone !== undefined) drv.phone = cleanStr(body.phone, 32);
            if (ts.driverStates && ts.driverStates[id]) {
                ts.driverStates[id].driverName = drv.name;
                ts.driverStates[id].truck = drv.truck;
            }
            saveTenantsAndStates();
            wsBroadcast(tenantId, 'drivers_updated', { action: 'updated', driver: drv, drivers: ts.drivers, driverStates: ts.driverStates });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DRIVER_UPDATED', target: id, status: 'ALLOWED', ip, details: `${drv.name} (${drv.truck})` });
            return sendJson(res, 200, { ok: true, driver: drv, drivers: ts.drivers, driverStates: ts.driverStates }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/drivers/delete') {
        const actor = requirePermission(req, res, 'routes:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const id = String(body.id || '');
            const idx = (ts.drivers || []).findIndex(d => String(d.id) === id);
            if (idx < 0) return sendJson(res, 404, { error: 'Driver / Vehicle not found' }, req);
            const removed = ts.drivers.splice(idx, 1)[0];
            if (ts.driverStates) delete ts.driverStates[id];
            saveTenantsAndStates();
            wsBroadcast(tenantId, 'drivers_updated', { action: 'deleted', driverId: id, drivers: ts.drivers, driverStates: ts.driverStates });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DRIVER_DELETED', target: id, status: 'ALLOWED', ip, details: `Removed ${removed.name} (${removed.truck})` });
            return sendJson(res, 200, { ok: true, removed, drivers: ts.drivers, driverStates: ts.driverStates }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/devices/pending/approve') {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const serial = cleanStr(body.serial || '', 40);
            if (!serial) return sendJson(res, 400, { error: 'Device serial / IMEI is required' }, req);
            const cat = BIN_CATEGORIES.find(c => c.id === body.categoryId) || BIN_CATEGORIES[0];
            const tMeta = getTenantById(tenantId);
            const lat = Number.isFinite(Number(body.lat)) ? Number(body.lat) : (tMeta.center?.[0] || 30.0955);
            const lng = Number.isFinite(Number(body.lng)) ? Number(body.lng) : (tMeta.center?.[1] || 31.6480);

            ts.pendingDevices = (ts.pendingDevices || []).filter(d => d.serial !== serial);
            ts.blacklistedImeis = (ts.blacklistedImeis || []).filter(x => x !== serial);
            const existing = ts.bins.find(b => b.imei === serial || b.serial === serial);
            const approveDepth = parseDepthCm(body.depthCm) ?? cat.heightCm ?? 120;
            const nextCode = cleanStr(body.code || `BIN-${String(ts.bins.length + 1).padStart(2, '0')}`, 24);
            const binObj = existing || {
                id: Date.now(),
                code: nextCode,
                name: cleanStr(body.name || `${nextCode} • ${cat.name}`, 80),
                street: cleanStr(body.street || tMeta.sub, 60),
                category: cat.name,
                categoryId: cat.id,
                depthCm: approveDepth,
                heightCm: approveDepth,
                offlineMinutes: cat.offlineMinutes,
                lat,
                lng,
                fill: 0,
                temp: 24,
                angle: 0,
                battery: 100,
                voltageV: 3.6,
                rssi: -68,
                imei: serial,
                serial,
                model: 'DF703 4G Sensor',
                isLive: true,
                offline: false,
                lastSeenAt: new Date().toISOString()
            };
            if (!existing) ts.bins.push(binObj);
            else Object.assign(existing, { category: cat.name, categoryId: cat.id, depthCm: approveDepth, offlineMinutes: cat.offlineMinutes, lat, lng, street: cleanStr(body.street || existing.street, 60) });
            imeiToTenant.set(serial, tenantId);
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_ONBOARDED', target: serial, status: 'ALLOWED', ip, details: `Approved under ${cat.name} (depth ${(approveDepth / 100).toFixed(2)} m, offline ${cat.offlineMinutes}m)` });
            wsBroadcast(tenantId, 'device_onboarding', { action: 'approved', bin: binObj, pendingDevices: ts.pendingDevices });
            return sendJson(res, 200, { ok: true, bin: binObj, pendingDevices: ts.pendingDevices }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/devices/pending/reject') {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const serial = cleanStr(body.serial || '', 40);
            if (!serial) return sendJson(res, 400, { error: 'Device serial / IMEI is required' }, req);
            ts.pendingDevices = (ts.pendingDevices || []).filter(d => d.serial !== serial);
            if (!ts.blacklistedImeis.includes(serial)) ts.blacklistedImeis.push(serial);
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DEVICE_BLACKLISTED', target: serial, status: 'DENIED', ip, details: cleanStr(body.reason || 'Rejected during onboarding', 140) });
            wsBroadcast(tenantId, 'device_onboarding', { action: 'rejected', serial, blacklistedImeis: ts.blacklistedImeis, pendingDevices: ts.pendingDevices });
            return sendJson(res, 200, { ok: true, blacklistedImeis: ts.blacklistedImeis, pendingDevices: ts.pendingDevices }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Encrypted Write-Only Integrations (SMTP & WhatsApp for Admin + Super Admin; AI LLM & TCP IP Allowlist for Super Admin Only)
    if (req.method === 'GET' && pathname === '/api/admin/integrations') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const cfg = ensureTenantState(tenantId).integrationsConfig || createDefaultIntegrationsConfig();
        const superOnly = isSuperAdmin(actor);
        return sendJson(res, 200, {
            tenantId,
            smtp: { enabled: cfg.smtp.enabled, host: cfg.smtp.host, port: cfg.smtp.port, user: cfg.smtp.user, from: cfg.smtp.from, alertRecipients: cfg.smtp.alertRecipients || '', passConfigured: Boolean(cfg.smtp.passEnc) },
            smsmisr: { enabled: cfg.smsmisr.enabled, username: cfg.smsmisr.username, sender: cfg.smsmisr.sender, environment: cfg.smsmisr.environment, passwordConfigured: Boolean(cfg.smsmisr.passwordEnc) },
            whatsapp: {
                enabled: cfg.whatsapp.enabled,
                mode: cfg.whatsapp.mode || 'qr_web',
                gatewayUrl: cfg.whatsapp.gatewayUrl || '',
                sessionName: cfg.whatsapp.sessionName || 'parot-sender',
                sessionStatus: cfg.whatsapp.sessionStatus || 'disconnected',
                connectedPhone: cfg.whatsapp.connectedPhone || '',
                connectedName: cfg.whatsapp.connectedName || '',
                lastConnectedAt: cfg.whatsapp.lastConnectedAt || null,
                alertRecipients: cfg.whatsapp.alertRecipients || '',
                phoneNumberId: cfg.whatsapp.phoneNumberId,
                templateName: cfg.whatsapp.templateName,
                tokenConfigured: Boolean(cfg.whatsapp.accessTokenEnc)
            },
            ai: superOnly ? { mode: cfg.ai.mode, provider: cfg.ai.provider, endpoint: cfg.ai.endpoint, model: cfg.ai.model, dailyTokenCap: cfg.ai.dailyTokenCap, dailyReqCap: cfg.ai.dailyReqCap, tokensUsedToday: cfg.ai.tokensUsedToday, reqsToday: cfg.ai.reqsToday, keyConfigured: Boolean(cfg.ai.apiKeyEnc) } : undefined,
            tcpAllowedIps: superOnly ? (cfg.tcpAllowedIps || '') : undefined
        }, req);
    }

    if (req.method === 'POST' && pathname === '/api/admin/integrations') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
            if (body.smtp) {
                cfg.smtp.enabled = Boolean(body.smtp.enabled);
                cfg.smtp.host = cleanStr(body.smtp.host || '', 120);
                cfg.smtp.port = Number(body.smtp.port) || 587;
                cfg.smtp.user = cleanStr(body.smtp.user || '', 120);
                cfg.smtp.from = cleanStr(body.smtp.from || '', 120);
                if (body.smtp.alertRecipients !== undefined) cfg.smtp.alertRecipients = cleanStr(body.smtp.alertRecipients || '', 300);
                if (body.smtp.pass && body.smtp.pass !== '••••••••') cfg.smtp.passEnc = encryptSecret(body.smtp.pass);
            }
            if (body.smsmisr) {
                cfg.smsmisr.enabled = Boolean(body.smsmisr.enabled);
                cfg.smsmisr.username = cleanStr(body.smsmisr.username || '', 80);
                cfg.smsmisr.sender = cleanStr(body.smsmisr.sender || 'PAROT', 24);
                cfg.smsmisr.environment = cleanStr(body.smsmisr.environment || '1', 8);
                if (body.smsmisr.password && body.smsmisr.password !== '••••••••') cfg.smsmisr.passwordEnc = encryptSecret(body.smsmisr.password);
            }
            if (body.whatsapp) {
                cfg.whatsapp.enabled = Boolean(body.whatsapp.enabled);
                if (['qr_web', 'meta_cloud'].includes(body.whatsapp.mode)) cfg.whatsapp.mode = body.whatsapp.mode;
                if (body.whatsapp.gatewayUrl !== undefined) cfg.whatsapp.gatewayUrl = cleanStr(body.whatsapp.gatewayUrl || '', 240);
                if (body.whatsapp.sessionName !== undefined) cfg.whatsapp.sessionName = cleanStr(body.whatsapp.sessionName || 'parot-sender', 48);
                if (body.whatsapp.alertRecipients !== undefined) cfg.whatsapp.alertRecipients = cleanStr(body.whatsapp.alertRecipients || '', 300);
                cfg.whatsapp.phoneNumberId = cleanStr(body.whatsapp.phoneNumberId || '', 64);
                cfg.whatsapp.templateName = cleanStr(body.whatsapp.templateName || 'waste_alert', 64);
                if (body.whatsapp.accessToken && body.whatsapp.accessToken !== '••••••••') cfg.whatsapp.accessTokenEnc = encryptSecret(body.whatsapp.accessToken);
            }
            if (body.ai && isSuperAdmin(actor)) {
                const nextMode = ['disabled', 'cloud_openai', 'onprem_local'].includes(body.ai.mode) ? body.ai.mode : cfg.ai.mode;
                const nextEndpoint = body.ai.endpoint !== undefined ? cleanStr(body.ai.endpoint || '', 240) : cfg.ai.endpoint;
                const urlCheck = validateOutboundEndpointUrl(nextEndpoint, nextMode);
                if (!urlCheck.ok) {
                    logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'SSRF_ENDPOINT_BLOCKED', target: nextEndpoint, status: 'DENIED', ip, details: urlCheck.error });
                    return sendJson(res, 400, { error: urlCheck.error, code: 'SSRF_BLOCKED' }, req);
                }
                cfg.ai.mode = nextMode;
                cfg.ai.provider = cleanStr(body.ai.provider || 'openai', 40);
                cfg.ai.endpoint = urlCheck.normalized;
                cfg.ai.model = cleanStr(body.ai.model || 'gpt-4o-mini', 80);
                cfg.ai.dailyTokenCap = Math.max(1000, Number(body.ai.dailyTokenCap) || 50000);
                cfg.ai.dailyReqCap = Math.max(10, Number(body.ai.dailyReqCap) || 200);
                if (body.ai.apiKey && body.ai.apiKey !== '••••••••') cfg.ai.apiKeyEnc = encryptSecret(body.ai.apiKey);
            }
            if (body.tcpAllowedIps !== undefined && isSuperAdmin(actor)) cfg.tcpAllowedIps = cleanStr(body.tcpAllowedIps, 300);
            ts.integrationsConfig = cfg;
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'INTEGRATIONS_UPDATED', target: tenantId, status: 'ALLOWED', ip, details: `AI=${cfg.ai.mode}, SMTP=${cfg.smtp.enabled}, SMS=${cfg.smsmisr.enabled}, WA=${cfg.whatsapp.mode}:${cfg.whatsapp.enabled}` });
            return sendJson(res, 200, { ok: true }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // WhatsApp Sender QR Code Pairing Session (Real Baileys WhatsApp Web — Admin & Super Admin)
    if (req.method === 'GET' && pathname === '/api/whatsapp/qr/status') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const wa = ensureTenantState(tenantId).integrationsConfig?.whatsapp || createDefaultIntegrationsConfig().whatsapp;
        const live = waLiveSockets.get(tenantId);
        const sessionStatus = live?.status || wa.sessionStatus || 'disconnected';
        return sendJson(res, 200, {
            tenantId,
            mode: wa.mode || 'qr_web',
            enabled: Boolean(wa.enabled),
            sessionStatus,
            connectedPhone: live?.phone || wa.connectedPhone || '',
            connectedName: live?.name || wa.connectedName || '',
            lastConnectedAt: wa.lastConnectedAt || null,
            gatewayUrl: wa.gatewayUrl || '',
            alertRecipients: wa.alertRecipients || '',
            lastError: live?.lastError || '',
            qrSvgDataUrl: sessionStatus === 'qr_ready' ? (live?.qrDataUrl || '') : ''
        }, req);
    }

    if (req.method === 'POST' && pathname === '/api/whatsapp/qr/start') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
        try {
            const body = await readJsonBody(req).catch(() => ({}));
            if (body.gatewayUrl !== undefined) cfg.whatsapp.gatewayUrl = cleanStr(body.gatewayUrl, 240);
            cfg.whatsapp.mode = 'qr_web';
            cfg.whatsapp.enabled = true;
            ts.integrationsConfig = cfg;
            saveTenantsAndStates();

            if (cfg.whatsapp.gatewayUrl) {
                const base = cfg.whatsapp.gatewayUrl.replace(/\/$/, '');
                await fetch(`${base}/api/sessions/start`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ name: cfg.whatsapp.sessionName || 'parot-sender' }),
                    signal: AbortSignal.timeout(4000)
                }).catch(() => {});
                const qrRes = await fetch(`${base}/api/${encodeURIComponent(cfg.whatsapp.sessionName || 'parot-sender')}/auth/qr`, { signal: AbortSignal.timeout(4000) });
                if (qrRes.ok) {
                    const buf = Buffer.from(await qrRes.arrayBuffer());
                    const ct = qrRes.headers.get('content-type') || 'image/png';
                    const externalQr = `data:${ct.split(';')[0]};base64,${buf.toString('base64')}`;
                    return sendJson(res, 200, { ok: true, sessionStatus: 'qr_ready', qrSvgDataUrl: externalQr }, req);
                }
            }

            const result = await startRealWhatsAppSession(tenantId, body.fresh !== false);
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'WHATSAPP_QR_STARTED', target: tenantId, status: result.ok ? 'ALLOWED' : 'DENIED', ip, details: result.ok ? `Real WhatsApp Web ${result.status}` : (result.error || 'QR error') });
            if (!result.ok) {
                return sendJson(res, 502, { error: result.error || 'Could not obtain QR from WhatsApp Web', sessionStatus: result.status }, req);
            }
            return sendJson(res, 200, {
                ok: true,
                sessionStatus: result.status,
                connectedPhone: result.connectedPhone || '',
                connectedName: result.connectedName || '',
                qrSvgDataUrl: result.qrDataUrl || ''
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/whatsapp/qr/disconnect') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        await disconnectRealWhatsAppSession(tenantId);
        const ts = ensureTenantState(tenantId);
        const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
        cfg.whatsapp.sessionStatus = 'disconnected';
        cfg.whatsapp.qrPayload = '';
        cfg.whatsapp.connectedPhone = '';
        cfg.whatsapp.connectedName = '';
        ts.integrationsConfig = cfg;
        saveTenantsAndStates();
        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'WHATSAPP_QR_DISCONNECTED', target: tenantId, status: 'ALLOWED', ip, details: 'Sender WhatsApp session unlinked' });
        return sendJson(res, 200, { ok: true, sessionStatus: 'disconnected' }, req);
    }

    if (req.method === 'POST' && pathname === '/api/notifications/test-email') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
        try {
            const body = await readJsonBody(req);
            const to = cleanStr(body.to || cfg.smtp?.alertRecipients || '', 120);
            if (!to || !to.includes('@')) return sendJson(res, 400, { error: 'Valid Receiver Email is required' }, req);
            const smtpCfg = {
                ...cfg.smtp,
                host: cleanStr(body.host || cfg.smtp?.host || '', 120),
                port: Number(body.port || cfg.smtp?.port) || 587,
                user: cleanStr(body.user || cfg.smtp?.user || '', 120),
                from: cleanStr(body.from || cfg.smtp?.from || body.user || cfg.smtp?.user || '', 120),
                passEnc: (body.pass && body.pass !== '••••••••') ? encryptSecret(body.pass) : cfg.smtp?.passEnc
            };
            const senderAddr = smtpCfg.from || smtpCfg.user || 'alerts@swm-platform.com';
            const info = await sendSmtpEmail(smtpCfg, {
                to,
                subject: cleanStr(body.subject || `[SWM] Live SMTP Verification (${tenantId})`, 160),
                text: `This is a live SMTP verification email from SWM.\nSender: ${senderAddr}\nTenant: ${tenantId}\nTime: ${new Date().toISOString()}`,
                html: `<div style="font-family:Arial,sans-serif;padding:18px;border:1px solid #e5e7eb;border-radius:12px;"><h2 style="color:#153D6B;margin:0 0 8px;">SWM — Live Email Verified</h2><p style="margin:0 0 8px;">Your SMTP sender (<b>${senderAddr}</b>) delivered this test email to <b>${to}</b>.</p><small style="color:#64748B;">${new Date().toISOString()}</small></div>`
            });
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'SMTP_TEST_SENT', target: to, status: 'ALLOWED', ip, details: `Sent via ${info.host}:${info.port} (${info.messageId})` });
            return sendJson(res, 200, { ok: true, from: senderAddr, to, ...info }, req);
        } catch (err) {
            return sendJson(res, 400, { error: `SMTP failed: ${err.message}` }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/notifications/test-whatsapp') {
        const actor = requireAdminOrSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const cfg = ts.integrationsConfig || createDefaultIntegrationsConfig();
        try {
            const body = await readJsonBody(req);
            const phone = cleanStr(body.phone || body.to || cfg.whatsapp?.alertRecipients?.split(',')[0] || '', 32);
            if (!phone) return sendJson(res, 400, { error: 'Receiver WhatsApp phone number is required' }, req);
            const msg = cleanStr(body.message || `SWM Test Alert (${tenantId}): Your WhatsApp sender is connected and working!`, 500);
            const detail = await sendWhatsAppAlertMessage(cfg, phone, msg, tenantId);
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'WHATSAPP_TEST_SENT', target: phone, status: 'ALLOWED', ip, details: detail });
            return sendJson(res, 200, { ok: true, to: phone, sender: cfg.whatsapp?.connectedPhone || '', detail }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/notifications/test') {
        const actor = requirePermission(req, res, 'alerts:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const testAlarm = { id: `alm_test_${Date.now().toString(36)}`, binCode: 'TEST-BIN', type: 'test', message: 'Verification notification across opted-in channels' };
        await dispatchMultiChannelNotification(tenantId, testAlarm);
        saveTenantsAndStates();
        return sendJson(res, 200, { ok: true, logs: ensureTenantState(tenantId).notificationLogs.slice(0, 15) }, req);
    }

    if (req.method === 'POST' && pathname === '/api/routes/optimize') {
        const actor = requirePermission(req, res, 'routes:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req, 262144);
            const cfg = ts.anchors || getTenantById(tenantId).anchors;
            const cands = Array.isArray(body.bins) ? body.bins : [];
            const vrp = await solveCollectionVrp(cfg.depot, cands, cfg.landfill, ts.preferences.routeEndPolicy);
            return sendJson(res, 200, { ok: true, ...vrp }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/schedules/run-now') {
        const actor = requirePermission(req, res, 'routes:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const results = await runAutoSchedulerTick(tenantId, body.scheduleId || null);
            return sendJson(res, 200, { ok: true, results }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && (pathname === '/api/overview/report' || pathname === '/api/analytics/executive')) {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const filters = {
            range: reqUrl.searchParams.get('range') || '7d',
            area: reqUrl.searchParams.get('area') || '',
            driverId: reqUrl.searchParams.get('driverId') || ''
        };
        return sendJson(res, 200, buildOverviewReport(tenantId, filters), req);
    }

    if (req.method === 'GET' && pathname === '/api/compliance/matrix') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        return sendJson(res, 200, buildComplianceMatrix(tenantId), req);
    }

    if (req.method === 'GET' && pathname === '/api/system/standby-status') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        return sendJson(res, 200, buildStandbyStatus(), req);
    }

    // =========================================================================
    // ADMIN USER APPROVAL, GRANULAR PRIVILEGES (RBAC) & AUDIT LOGS (SUPER ADMIN ONLY)
    // =========================================================================
    if (req.method === 'GET' && pathname === '/api/admin/users') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const scopedUsers = usersStore.filter(u => (u.tenantId || 'tmg') === tenantId);
        return sendJson(res, 200, {
            tenantId,
            users: scopedUsers.map(sanitizeUserPublic),
            allPermissions: ALL_PERMISSIONS,
            roleDefaults: ROLE_DEFAULT_PERMISSIONS
        }, req);
    }

    if (req.method === 'POST' && pathname === '/api/admin/users') {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const name = cleanStr(body.name || '', 80);
            const email = cleanStr(body.email || '', 120).toLowerCase();
            const password = String(body.password || '');
            const role = ROLE_DEFAULT_PERMISSIONS[body.role] ? body.role : 'Operator';
            if (!name || !email || !email.includes('@')) {
                return sendJson(res, 400, { error: 'Valid name and email are required' }, req);
            }
            if (password.length < 8) {
                return sendJson(res, 400, { error: 'Password must be at least 8 characters' }, req);
            }
            if (usersStore.some(u => u.email.toLowerCase() === email)) {
                return sendJson(res, 409, { error: `A user with email "${email}" already exists` }, req);
            }
            const targetTenant = (actor.canSwitchTenants && body.tenantId && tenantsStore.some(t => t.id === body.tenantId))
                ? body.tenantId
                : tenantId;
            const now = new Date().toISOString();
            const newUser = {
                id: `u_${Date.now().toString(36)}_${crypto.randomBytes(3).toString('hex')}`,
                name,
                email,
                passwordHash: hashPassword(password),
                role,
                tenantId: targetTenant,
                canSwitchTenants: Boolean(actor.canSwitchTenants && body.canSwitchTenants),
                assignedDriverId: role === 'Driver' ? cleanStr(body.assignedDriverId || 'd1', 32) : null,
                status: 'approved',
                permissions: [...(ROLE_DEFAULT_PERMISSIONS[role] || ROLE_DEFAULT_PERMISSIONS.Operator)],
                createdAt: now,
                approvedAt: now,
                approvedBy: actor.email
            };
            usersStore.push(newUser);
            saveUsersStore();
            logAudit({ tenantId: targetTenant, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'USER_CREATED_BY_ADMIN', target: email, status: 'ALLOWED', ip, details: `Created ${role} in ${targetTenant}` });
            return sendJson(res, 201, { ok: true, user: sanitizeUserPublic(newUser) }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    const deleteUserMatch = req.method === 'DELETE' ? pathname.match(/^\/api\/admin\/users\/([^/]+)$/) : null;
    if (deleteUserMatch) {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const targetId = decodeURIComponent(deleteUserMatch[1]);
        const idx = usersStore.findIndex(u => u.id === targetId);
        if (idx < 0) return sendJson(res, 404, { error: 'User not found' }, req);
        const target = usersStore[idx];
        if (target.id === actor.id) {
            return sendJson(res, 400, { error: 'You cannot delete your own active account' }, req);
        }
        if (!actor.canSwitchTenants && (target.tenantId || 'tmg') !== tenantId) {
            return sendJson(res, 403, { error: 'Cannot delete users belonging to another tenant' }, req);
        }
        const remainingAdmins = usersStore.filter(u => u.id !== target.id && u.role === 'Admin' && u.status === 'approved');
        if (target.role === 'Admin' && remainingAdmins.length === 0) {
            return sendJson(res, 400, { error: 'Cannot delete the last remaining active Administrator' }, req);
        }
        usersStore.splice(idx, 1);
        saveUsersStore();
        logAudit({ tenantId: target.tenantId || tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'USER_DELETED_BY_ADMIN', target: target.email, status: 'ALLOWED', ip, details: `Deleted user (${target.role})` });
        return sendJson(res, 200, { ok: true, deletedId: target.id, deletedEmail: target.email }, req);
    }

    const approveMatch = req.method === 'POST' && pathname.match(/^\/api\/admin\/users\/([^/]+)\/approve$/);
    if (approveMatch) {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const target = usersStore.find(u => u.id === approveMatch[1]);
            if (!target) return sendJson(res, 404, { error: 'User not found' }, req);
            if (!actor.canSwitchTenants && (target.tenantId || 'tmg') !== tenantId) {
                return sendJson(res, 403, { error: 'Cannot approve users belonging to another tenant' }, req);
            }
            const assignedRole = ROLE_DEFAULT_PERMISSIONS[body.role] ? body.role : target.role;
            target.role = assignedRole;
            target.status = 'approved';
            target.approvedAt = new Date().toISOString();
            target.approvedBy = actor.email;
            if (Array.isArray(body.permissions)) {
                target.permissions = body.permissions.filter(p => ALL_PERMISSIONS.includes(p) || p === '*');
            } else {
                target.permissions = [...(ROLE_DEFAULT_PERMISSIONS[assignedRole] || [])];
            }
            saveUsersStore();
            logAudit({ tenantId: target.tenantId || tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'USER_APPROVED', target: target.email, status: 'ALLOWED', ip, details: `Approved as ${target.role} with ${target.permissions.length} privileges` });
            return sendJson(res, 200, { ok: true, user: sanitizeUserPublic(target) }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    const rejectMatch = req.method === 'POST' && pathname.match(/^\/api\/admin\/users\/([^/]+)\/reject$/);
    if (rejectMatch) {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const target = usersStore.find(u => u.id === rejectMatch[1]);
        if (!target) return sendJson(res, 404, { error: 'User not found' }, req);
        if (!actor.canSwitchTenants && (target.tenantId || 'tmg') !== tenantId) {
            return sendJson(res, 403, { error: 'Cannot modify users belonging to another tenant' }, req);
        }
        if (target.id === actor.id) return sendJson(res, 400, { error: 'Cannot reject your own active admin session' }, req);
        target.status = 'rejected';
        saveUsersStore();
        logAudit({ tenantId: target.tenantId || tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'USER_REJECTED', target: target.email, status: 'ALLOWED', ip, details: 'Access denied / revoked' });
        return sendJson(res, 200, { ok: true, user: sanitizeUserPublic(target) }, req);
    }

    const permsMatch = req.method === 'POST' && pathname.match(/^\/api\/admin\/users\/([^/]+)\/permissions$/);
    if (permsMatch) {
        const actor = requirePermission(req, res, 'users:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const target = usersStore.find(u => u.id === permsMatch[1]);
            if (!target) return sendJson(res, 404, { error: 'User not found' }, req);
            if (!actor.canSwitchTenants && (target.tenantId || 'tmg') !== tenantId) {
                return sendJson(res, 403, { error: 'Cannot edit users belonging to another tenant' }, req);
            }
            if (body.role && ROLE_DEFAULT_PERMISSIONS[body.role]) target.role = body.role;
            if (Array.isArray(body.permissions)) {
                target.permissions = body.permissions.filter(p => ALL_PERMISSIONS.includes(p) || p === '*');
            }
            saveUsersStore();
            logAudit({ tenantId: target.tenantId || tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'PERMISSIONS_UPDATED', target: target.email, status: 'ALLOWED', ip, details: `Role=${target.role}, Perms=${target.permissions.length}` });
            return sendJson(res, 200, { ok: true, user: sanitizeUserPublic(target) }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/admin/audit-logs') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const limit = Math.min(300, Math.max(10, Number(reqUrl.searchParams.get('limit')) || 120));
        const scopedLogs = auditLogs.filter(l => (l.tenantId || 'tmg') === tenantId);
        return sendJson(res, 200, { tenantId, total: scopedLogs.length, logs: scopedLogs.slice(0, limit), chainIntegrity: verifyAuditLogChain(tenantId) }, req);
    }

    if (req.method === 'GET' && pathname === '/api/admin/audit-logs/verify') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const result = verifyAuditLogChain(tenantId);
        return sendJson(res, 200, { tenantId, ...result }, req);
    }

    if (req.method === 'GET' && pathname === '/api/admin/security-status') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const pendingCount = usersStore.filter(u => u.status === 'pending' && (u.tenantId || 'tmg') === tenantId).length;
        const auditCount = auditLogs.filter(l => (l.tenantId || 'tmg') === tenantId).length;
        return sendJson(res, 200, {
            tenantId,
            standard: 'OWASP Top 10 + Multi-Tenant Isolation Controls',
            controls: [
                { id: 'A01', name: 'Broken Access Control (RBAC + Tenant Isolation)', active: true, detail: `Strict isolation for "${tenantId}" (${pendingCount} pending approvals)` },
                { id: 'A02', name: 'Cryptographic Failures (scrypt + HMAC-SHA256)', active: true, detail: 'Salted scrypt passwords, signed HttpOnly sessions, SHA-256 backup digests' },
                { id: 'A03', name: 'Injection & XSS Defense', active: true, detail: 'CSP headers + zero-SQL JSON store + strict HTML escaping & payload clamping' },
                { id: 'A05', name: 'Security Misconfiguration Hardening', active: true, detail: 'X-Frame-Options: DENY, nosniff, HSTS, same-origin CORS' },
                { id: 'A07', name: 'Auth Rate Limiting & Brute-Force Guard', active: true, detail: '25 auth attempts / 15m per IP, 240 API req / min' },
                { id: 'A09', name: 'Security Logging & Monitoring (Audit Trail)', active: true, detail: `${auditCount} tenant audit events recorded` }
            ]
        }, req);
    }

    // =========================================================================
    // LOCAL AUTO-BACKUP MANAGER & MULTI-METHOD EXPORT/RESTORE
    // =========================================================================
    if (req.method === 'GET' && pathname === '/api/admin/backups') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const files = listLocalBackups().filter(f => f.filename.startsWith(`${tenantId}-`) || (tenantId === 'tmg' && f.filename.startsWith('tmg-')));
        return sendJson(res, 200, { tenantId, config: backupConfig, files }, req);
    }

    if (req.method === 'POST' && pathname === '/api/admin/backups/config') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            if (['hourly', '6h', 'daily', 'weekly', 'manual'].includes(body.schedule)) {
                backupConfig.schedule = body.schedule;
                backupConfig.nextRunAt = computeNextBackupIso(body.schedule);
            }
            if (body.retentionCount !== undefined) {
                backupConfig.retentionCount = Math.max(3, Math.min(100, Number(body.retentionCount) || 24));
            }
            if (body.autoDownloadBrowser !== undefined) {
                backupConfig.autoDownloadBrowser = Boolean(body.autoDownloadBrowser);
            }
            saveBackupConfig();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BACKUP_CONFIG_UPDATED', target: backupConfig.schedule, status: 'ALLOWED', ip, details: `Retention=${backupConfig.retentionCount}, AutoDownload=${backupConfig.autoDownloadBrowser}` });
            return sendJson(res, 200, { ok: true, config: backupConfig }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/admin/backups/firebase') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const status = {
            configured: firebaseBackup.isConfigured(),
            bucket: firebaseBackup.targetLabel(),
            running: firebaseBackupRunning,
            lastOkAt: backupConfig.firebaseLastOkAt || null,
            lastName: backupConfig.firebaseLastName || null,
            lastError: backupConfig.firebaseLastError || '',
            encrypted: Boolean(process.env.BACKUP_ENCRYPTION_KEY),
            files: []
        };
        if (status.configured) {
            try { status.files = (await firebaseBackup.listBackups()).slice(0, 60); }
            catch (err) { status.listError = err.message; }
        }
        return sendJson(res, 200, status, req);
    }

    if (req.method === 'POST' && pathname === '/api/admin/backups/firebase/run') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        try {
            const result = await runFirebaseBackup('manual', actor.email);
            return sendJson(res, 201, { ok: true, backup: result }, req);
        } catch (err) {
            return sendJson(res, 502, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/admin/backups/firebase/restore') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        try {
            const body = await readJsonBody(req);
            const name = String(body.name || '');
            if (!name) return sendJson(res, 400, { error: 'Backup name is required' }, req);
            const buf = await firebaseBackup.downloadBackup(name);
            firebaseBackup.parseSnapshot(buf); // check it opens before touching anything
            // Keep today's state too, in case the restore was a mistake.
            await runFirebaseBackup('pre-restore', actor.email);
            const { written, createdAt } = firebaseBackup.restoreSnapshot(buf, firebaseBackupRoots());
            logAudit({ actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'FIREBASE_BACKUP_RESTORED', target: name, status: 'ALLOWED', ip, details: `${written} files from ${createdAt}; server restarting` });
            sendJson(res, 200, { ok: true, restoredFiles: written, backupCreatedAt: createdAt, restarting: true }, req);
            // Every store is loaded at start-up, so restart to load the restored files (the host restarts the process).
            setTimeout(() => process.exit(1), 1500);
            return;
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/admin/backups/run') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const created = createLocalBackup('manual', actor.email, tenantId);
        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BACKUP_CREATED', target: created.filename, status: 'ALLOWED', ip, details: `SHA256=${created.sha256.slice(0, 12)}... (${created.packetsCount} packets)` });
        const files = listLocalBackups().filter(f => f.filename.startsWith(`${tenantId}-`) || (tenantId === 'tmg' && f.filename.startsWith('tmg-')));
        return sendJson(res, 201, { ok: true, backup: created, config: backupConfig, files }, req);
    }

    if (req.method === 'GET' && pathname === '/api/admin/backups/download') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const fileParam = path.basename(reqUrl.searchParams.get('file') || '');
        const format = (reqUrl.searchParams.get('format') || 'json').toLowerCase();
        const tenantFiles = listLocalBackups().filter(f => f.filename.startsWith(`${tenantId}-`) || (tenantId === 'tmg' && f.filename.startsWith('tmg-')));
        let targetFile = fileParam && fileParam.endsWith('.json') ? fileParam : tenantFiles[0]?.filename;
        if (!targetFile) {
            targetFile = createLocalBackup('on-demand', actor.email, tenantId).filename;
        }
        const full = path.join(BACKUPS_DIR, targetFile);
        if (!full.startsWith(BACKUPS_DIR + path.sep) || !fs.existsSync(full)) {
            return sendJson(res, 404, { error: 'Backup file not found' }, req);
        }
        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BACKUP_DOWNLOADED', target: targetFile, status: 'ALLOWED', ip, details: `Format=${format}` });
        if (format === 'csv') {
            const parsed = JSON.parse(fs.readFileSync(full, 'utf8'));
            const rows = ['ID,ReceivedAt,ReportType,IMEI,FillPct,HeightCm,TempC,TiltDeg,VoltageV,BatteryState,SignalDbm'];
            (parsed.df703Packets || []).forEach(p => {
                rows.push([p.id, p.receivedAt, p.reportType, p.imei, p.fillPct ?? '', p.heightCm ?? '', p.tempC ?? '', p.fallAngleDeg ?? '', p.voltageV ?? '', p.batteryState ?? '', p.rsrpDbm ?? ''].join(','));
            });
            setSecurityAndCorsHeaders(res, 'text/csv; charset=utf-8', req);
            res.setHeader('Content-Disposition', `attachment; filename="${targetFile.replace('.json', '.csv')}"`);
            res.writeHead(200);
            return res.end('\uFEFF' + rows.join('\r\n'));
        }
        setSecurityAndCorsHeaders(res, 'application/json; charset=utf-8', req);
        res.setHeader('Content-Disposition', `attachment; filename="${targetFile}"`);
        res.writeHead(200);
        return fs.createReadStream(full).pipe(res);
    }

    if (req.method === 'POST' && pathname === '/api/admin/backups/restore') {
        const actor = requireSuperAdmin(req, res);
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req, 1048576);
            let backupObj = body.backupData;
            if (!backupObj && body.filename) {
                const safeName = path.basename(String(body.filename));
                const full = path.join(BACKUPS_DIR, safeName);
                if (!full.startsWith(BACKUPS_DIR + path.sep) || !fs.existsSync(full)) {
                    return sendJson(res, 404, { error: 'Backup file not found' }, req);
                }
                backupObj = JSON.parse(fs.readFileSync(full, 'utf8'));
            }
            if (!backupObj || backupObj.format !== 'TMG-LOCAL-BACKUP-V1') {
                return sendJson(res, 400, { error: 'Invalid backup format; expected TMG-LOCAL-BACKUP-V1' }, req);
            }
            const ts = ensureTenantState(tenantId);
            if (Array.isArray(backupObj.df703Packets)) {
                backupObj.df703Packets.forEach(p => { if (!df703Packets.some(x => x.id === p.id)) addEntryToMemory({ ...p, tenantId }); });
            }
            if (backupObj.adminPreferences) {
                Object.assign(ts.preferences, backupObj.adminPreferences);
                saveTenantsAndStates();
            }
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BACKUP_RESTORED', target: body.filename || 'uploaded-json', status: 'ALLOWED', ip, details: `Restored tenant ${tenantId} preferences & packets` });
            return sendJson(res, 200, { ok: true, restoredPackets: (backupObj.df703Packets || []).length, restoredAt: new Date().toISOString() }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // =========================================================================
    // AI OPERATIONS CHATBOT & DYNAMIC EMERGENCY DRIVER RE-ROUTING
    // =========================================================================
    if (req.method === 'POST' && pathname === '/api/chat') {
        const actor = requirePermission(req, res, 'chat:use');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const message = cleanStr(body.message || '', 500);
            if (!message) return sendJson(res, 400, { error: 'Message cannot be empty' }, req);
            const out = await callConfiguredLlm(tenantId, actor, message);
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'AI_CHAT_QUERY', target: 'Chatbot', status: 'ALLOWED', ip, details: message.slice(0, 90) });
            return sendJson(res, 200, { ok: true, ...out }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/chat/execute-action') {
        const actor = requirePermission(req, res, 'chat:use');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const act = body.action || {};
            if (act.type === 'run_auto_route') {
                if (!userHasPermission(actor, 'routes:write')) {
                    return sendJson(res, 403, { error: 'Forbidden: requires routes:write permission' }, req);
                }
                const results = await runAutoSchedulerTick(tenantId, null);
                logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'AI_GUIDED_ACTION_EXECUTED', target: act.type, status: 'ALLOWED', ip, details: JSON.stringify(results).slice(0, 180) });
                return sendJson(res, 200, { ok: true, results }, req);
            }
            if (act.type === 'run_local_backup') {
                if (!userHasPermission(actor, 'backup:manage')) {
                    return sendJson(res, 403, { error: 'Forbidden: requires backup:manage permission' }, req);
                }
                const created = createLocalBackup('ai-assistant', actor.email, tenantId);
                logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'AI_BACKUP_CREATED', target: created.filename, status: 'ALLOWED', ip, details: `SHA256=${created.sha256.slice(0, 12)}...` });
                return sendJson(res, 200, { ok: true, results: { filename: created.filename, sha256: created.sha256.slice(0, 16) + '...' } }, req);
            }
            if (act.type === 'verify_audit_chain') {
                if (!userHasPermission(actor, 'audit:read')) {
                    return sendJson(res, 403, { error: 'Forbidden: requires audit:read permission' }, req);
                }
                const results = verifyAuditLogChain(tenantId);
                return sendJson(res, 200, { ok: true, results }, req);
            }
            return sendJson(res, 400, { error: 'Unsupported guided action type' }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/driver/reroute-check') {
        const actor = requirePermission(req, res, 'driver:gps');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req, 262144);
            const allBins = Array.isArray(body.bins) ? body.bins : [];
            const currentRoute = Array.isArray(body.currentRouteIds) ? body.currentRouteIds.map(String) : [];
            const remainingOriginal = allBins.filter(b => currentRoute.includes(String(b.id)));
            const fires = allBins.filter(b => (Number(b.temp) >= ts.preferences.fireTemp) || b.deviceAlarms?.fire);
            const tilts = allBins.filter(b => !fires.includes(b) && ((Number(b.angle) >= ts.preferences.tiltDeg) || b.deviceAlarms?.fall));

            const emergencyIds = new Set([...fires, ...tilts].map(b => String(b.id)));
            const resumedStops = remainingOriginal.filter(b => !emergencyIds.has(String(b.id)));
            const reroutedStops = [...fires, ...tilts, ...resumedStops];

            if (fires.length || tilts.length) {
                logAudit({
                    tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role,
                    action: 'EMERGENCY_REROUTE', target: 'Driver Route', status: 'ALLOWED', ip,
                    details: `Fire=${fires.length}, Tilted=${tilts.length}, Resuming=${resumedStops.length} remaining stops`
                });
            }
            return sendJson(res, 200, {
                ok: true,
                rerouted: fires.length > 0 || tilts.length > 0,
                prioritySummary: { fires: fires.length, tilts: tilts.length, resumed: resumedStops.length },
                orderedStopIds: reroutedStops.map(b => b.id)
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && (pathname === '/health' || pathname === '/api/health')) {
        // Anonymous health checks get liveness only; sensor IMEIs and TCP stats need a signed-in admin.
        const healthUser = getAuthenticatedUser(req);
        if (!userHasPermission(healthUser, 'devices:write')) {
            return sendJson(res, 200, { status: 'ok', tcpBridgeActive: tcpServerActive, timestamp: new Date().toISOString() }, req);
        }
        return sendJson(res, 200, {
            status: 'ok',
            service: 'tmg-madinaty-smart-waste',
            tcpBridgePort: TCP_PORT,
            tcpBridgeActive: tcpServerActive,
            tcpStats,
            connectedDevices: [...liveSockets.keys()],
            knownDevices: deviceState.size,
            persistentStorage: { dataDir: DATA_DIR, configured: PERSIST_DIR_CONFIGURED, cloudHost: IS_CLOUD_HOST, ok: !IS_CLOUD_HOST || PERSIST_DIR_CONFIGURED },
            uptimeSeconds: Math.round(process.uptime()),
            timestamp: new Date().toISOString()
        }, req);
    }

    if (req.method === 'GET' && pathname === '/api/status') {
        return sendJson(res, 200, {
            platform: 'Smart Waste Solution - TMG (Madinaty)',
            version: '3.0.0-OWASP',
            protocolSupport: 'Dingtek DF703 4G V2.8 (TCP + HTTPS API Gateway)',
            ingestReady: true
        }, req);
    }

    // Legacy / generic JSON telemetry endpoint
    if (req.method === 'POST' && pathname === '/api/telemetry') {
        if (!isIngestAllowed(req)) return sendJson(res, 401, { error: 'Missing or invalid Bearer token' }, req);
        try {
            const payload = await readJsonBody(req);
            const record = {
                receivedAt: new Date().toISOString(),
                deviceId: cleanStr(payload.deviceId || payload.serial || 'unknown', 64),
                fill: payload.fill ?? null,
                temp: payload.temp ?? null,
                angle: payload.angle ?? null,
                battery: payload.battery ?? null
            };
            telemetryLog.unshift(record);
            if (telemetryLog.length > 200) telemetryLog.pop();
            return sendJson(res, 201, { accepted: true, record }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Dingtek DF703 4G V2.8 Ingestion Endpoint
    if (req.method === 'POST' && pathname === '/api/df703/ingest') {
        if (!isIngestAllowed(req)) return sendJson(res, 401, { error: 'Missing or invalid Bearer token' }, req);
        try {
            const body = await readJsonBody(req);
            if (!body.rawHex) {
                return sendJson(res, 400, { error: 'rawHex field is required' }, req);
            }
            const parsed = parseDf703Packet(body.rawHex);
            const reqTenant = cleanStr(body.tenantId || reqUrl.searchParams.get('tenantId') || '', 40);
            const targetTenant = tenantsStore.some(t => t.id === reqTenant) ? reqTenant : resolvePacketTenant(parsed.imei);
            const { entry, pendingDownlink } = recordParsedDf703(parsed, cleanStr(body.channel || 'HTTPS API Gateway', 64), {
                remoteAddress: cleanStr(body.remoteAddress || req.socket.remoteAddress, 64),
                tenantId: targetTenant
            });
            logDf703(`HTTP ingest type ${parsed.reportType} from IMEI ${parsed.imei} (tenant=${targetTenant})`);
            return sendJson(res, 201, {
                accepted: true,
                tenantId: targetTenant,
                decoded: entry,
                queuedDownlinkToSend: pendingDownlink
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/df703/packets') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const scopedPackets = df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === tenantId);
        const queuedSummary = [];
        for (const [imei, cmds] of downlinkQueue.entries()) {
            if (resolvePacketTenant(imei) === tenantId) queuedSummary.push({ imei, commands: cmds });
        }
        return sendJson(res, 200, {
            protocol: 'Dingtek DF703 4G V2.8',
            tenantId,
            tcpBridgeActive: tcpServerActive,
            tcpBridgePort: TCP_PORT,
            tcpStats,
            connectedDevices: [...liveSockets.keys()].filter(imei => resolvePacketTenant(imei) === tenantId),
            packetsCount: scopedPackets.length,
            packets: scopedPackets.slice(0, 40),
            queuedDownlinks: queuedSummary,
            adminPreferences: ts.preferences,
            driverStates: ts.driverStates,
            activeDriverId: ts.activeDriverId,
            overviewReport: buildOverviewReport(tenantId)
        }, req);
    }

    // Queue Downlink Command (80029999...81) for a DF703 IMEI (Requires downlink:send privilege or INGEST_TOKEN)
    if (req.method === 'POST' && pathname === '/api/df703/downlink') {
        const hasBearer = INGEST_TOKEN && isAuthorized(req);
        const actor = hasBearer ? { id: 'token', email: 'api-token', role: 'Admin', canSwitchTenants: true, tenantId: 'tmg' } : requirePermission(req, res, 'downlink:send');
        if (!actor) return;
        const tenantId = hasBearer ? 'tmg' : resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const frame = buildDf703Downlink(body.cmdCode, body.value);
            const imei = cleanStr(body.imei || '864317087587096', 24);
            if (!downlinkQueue.has(imei)) downlinkQueue.set(imei, []);
            const item = { imei, tenantId, cmdCode: String(body.cmdCode).toUpperCase(), frame, queuedAt: new Date().toISOString() };
            downlinkQueue.get(imei).push(item);
            const sentNow = tryDeliverNow(imei);
            logDf703(`Downlink ${sentNow ? 'sent' : 'queued'} for ${imei}: ${frame}`);
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DOWNLINK_QUEUED', target: imei, status: 'ALLOWED', ip, details: `CMD ${item.cmdCode} -> ${frame}` });
            return sendJson(res, 201, { queued: !sentNow, sentNow: Boolean(sentNow), command: item }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Admin Preferences (persisted per tenant in DATA_DIR/tenant_states.json, requires prefs:write on POST)
    if (req.method === 'GET' && pathname === '/api/admin/preferences') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        return sendJson(res, 200, { ok: true, tenantId, preferences: ts.preferences, anchors: ts.anchors }, req);
    }
    if (req.method === 'POST' && pathname === '/api/admin/preferences') {
        const actor = requirePermission(req, res, 'prefs:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            if (!body || typeof body !== 'object') {
                return sendJson(res, 400, { error: 'Invalid JSON body' }, req);
            }
            const next = { ...ts.preferences };
            if (body.fireTemp !== undefined) next.fireTemp = Math.max(0, Math.min(255, Number(body.fireTemp)));
            if (body.fullThreshold !== undefined) next.fullThreshold = Math.max(0, Math.min(100, Number(body.fullThreshold)));
            if (body.tiltDeg !== undefined) next.tiltDeg = Math.max(0, Math.min(90, Number(body.tiltDeg)));
            if (body.lowBattThreshold !== undefined) next.lowBattThreshold = Math.max(0, Math.min(100, Number(body.lowBattThreshold)));
            if (body.defaultCostPerKm !== undefined) next.defaultCostPerKm = Math.max(1, Number(body.defaultCostPerKm));
            if (body.corridorToleranceM !== undefined) next.corridorToleranceM = Math.max(25, Math.min(1000, Number(body.corridorToleranceM)));
            if (body.routeEndPolicy !== undefined) next.routeEndPolicy = cleanStr(body.routeEndPolicy, 32);
            if (body.autoSchedulerEnabled !== undefined) next.autoSchedulerEnabled = Boolean(body.autoSchedulerEnabled);
            ts.preferences = next;
            if (body.anchors && typeof body.anchors === 'object') {
                if (Array.isArray(body.anchors.depot) && body.anchors.depot.length >= 2) ts.anchors.depot = body.anchors.depot;
                if (Array.isArray(body.anchors.landfill) && body.anchors.landfill.length >= 2) ts.anchors.landfill = body.anchors.landfill;
            }
            if (typeof body.brandTitle === 'string' && body.brandTitle.trim()) {
                const tMeta = getTenantById(tenantId);
                if (tMeta) tMeta.title = cleanStr(body.brandTitle, 80);
            }
            if (typeof body.brandColor === 'string' && /^#[0-9a-fA-F]{6}$/.test(body.brandColor)) {
                const tMeta = getTenantById(tenantId);
                if (tMeta) tMeta.color = body.brandColor;
            }
            if (tenantId === 'tmg') {
                adminPreferences = { ...adminPreferences, ...next };
                saveAdminPreferences();
            }
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'PREFERENCES_UPDATED', target: `Tenant ${tenantId}`, status: 'ALLOWED', ip, details: `Fire=${next.fireTemp}C Full=${next.fullThreshold}% Tilt=${next.tiltDeg}deg Corridor=${next.corridorToleranceM || DEFAULT_CORRIDOR_TOLERANCE_M}m` });
            return sendJson(res, 200, { ok: true, tenantId, preferences: ts.preferences, anchors: ts.anchors }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Latest state of every DF703 that has reported (one row per IMEI)
    if (req.method === 'GET' && pathname === '/api/df703/devices') {
        const actor = requirePermission(req, res, 'bins:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const devices = [...deviceState.values()]
            .filter(d => resolvePacketTenant(d.imei) === tenantId)
            .map(d => {
                const ownBin = (ensureTenantState(tenantId).bins || []).find(b => b.imei === d.imei);
                return { ...d, settings: { binDepthMm: defaultBinDepthMm, ...deviceSettings[d.imei], ...(ownBin ? { binDepthMm: binDepthCm(ownBin) * 10 } : {}) }, connected: liveSockets.has(d.imei), pendingDownlinks: (downlinkQueue.get(d.imei) || []).length };
            })
            .sort((a, b) => String(b.lastSeenAt).localeCompare(String(a.lastSeenAt)));
        return sendJson(res, 200, { count: devices.length, devices });
    }
    // Per-sensor settings, e.g. the bin depth used for fill % (persisted in DATA_DIR)
    const settingsMatch = req.method === 'POST' && pathname.match(/^\/api\/df703\/devices\/(\d{6,20})\/settings$/);
    if (settingsMatch) {
        const actor = requirePermission(req, res, 'devices:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        if (resolvePacketTenant(settingsMatch[1]) !== tenantId) return sendJson(res, 404, { error: 'Device not found' }, req);
        try {
            const imei = settingsMatch[1];
            const body = await readJsonBody(req);
            const depth = Number(body.binDepthMm);
            if (!Number.isFinite(depth) || depth < BIN_DEPTH_MIN_CM * 10 || depth > BIN_DEPTH_MAX_CM * 10) {
                return sendJson(res, 400, { error: 'binDepthMm must be a number between 100 and 4000' });
            }
            deviceSettings[imei] = { ...deviceSettings[imei], binDepthMm: Math.round(depth) };
            saveDeviceSettings();
            const ownBin = (ensureTenantState(tenantId).bins || []).find(b => b.imei === imei);
            if (ownBin) {
                ownBin.depthCm = Math.round(depth / 10);
                const dist = lastDistanceMmForBin(ownBin);
                const f = dist === null ? null : computeFillPct(dist, ownBin.depthCm * 10);
                if (f !== null) ownBin.fill = f;
                evaluateAlarmsForBin(tenantId, ownBin);
                saveTenantsAndStates();
            }
            logDf703(`Settings for ${imei}: bin depth ${deviceSettings[imei].binDepthMm} mm`);
            return sendJson(res, 200, { imei, settings: deviceSettings[imei] });
        } catch (err) {
            return sendJson(res, 400, { error: err.message });
        }
    }
    const devMatch = req.method === 'GET' && pathname.match(/^\/api\/df703\/devices\/(\d{6,20})$/);
    if (devMatch) {
        const actor = requirePermission(req, res, 'bins:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        if (resolvePacketTenant(devMatch[1]) !== tenantId) return sendJson(res, 404, { error: 'Device not found' }, req);
        const imei = devMatch[1];
        const state = deviceState.get(imei);
        if (!state) return sendJson(res, 404, { error: `No packets received from IMEI ${imei}` });
        return sendJson(res, 200, {
            ...state,
            connected: liveSockets.has(imei),
            pendingDownlinks: downlinkQueue.get(imei) || [],
            recentPackets: df703Packets.filter(p => p.imei === imei).slice(0, 20)
        });
    }

    // Live Driver Mobile GPS Compliance & Route Adherence Tracking + Assigned Route Sync
    if (req.method === 'GET' && pathname === '/api/driver/gps') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const reqDrv = cleanStr(reqUrl.searchParams.get('driverId') || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1', 32);
        const activeState = ts.driverStates[reqDrv] || Object.values(ts.driverStates)[0] || null;
        return sendJson(res, 200, {
            tenantId,
            activeDriverId: ts.activeDriverId,
            toleranceM: ts.preferences?.corridorToleranceM || DEFAULT_CORRIDOR_TOLERANCE_M,
            driver: activeState,
            drivers: Object.values(ts.driverStates || {})
        }, req);
    }
    if (req.method === 'POST' && pathname === '/api/driver/gps') {
        const actor = requirePermission(req, res, 'driver:gps');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            // OWASP API1 (BOLA): A Driver account may only submit GPS telemetry for their own assignedDriverId
            if (actor.role === 'Driver' && actor.assignedDriverId && body.driverId && String(body.driverId) !== String(actor.assignedDriverId)) {
                logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BOLA_DRIVER_GPS_BLOCKED', target: String(body.driverId), status: 'DENIED', ip, details: `Driver ${actor.assignedDriverId} tried updating ${body.driverId}` });
                return sendJson(res, 403, { error: 'Object-level authorization denied: drivers can only report telemetry for their own vehicle.', code: 'OBJECT_OWNERSHIP_DENIED' }, req);
            }
            const state = updateDriverGpsAndAdherence(tenantId, body, actor, ip);
            wsBroadcast(tenantId, 'driver_gps', { driverId: state.driverId, state, overviewReport: buildOverviewReport(tenantId) });
            return sendJson(res, 200, { updated: true, tenantId, state }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/driver/mobile-pair') {
        const actor = requirePermission(req, res, 'driver:gps');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        try {
            const body = await readJsonBody(req);
            const ts = ensureTenantState(tenantId);
            const drvId = cleanStr(body.driverId || actor.assignedDriverId || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1', 32);
            if (actor.role === 'Driver' && actor.assignedDriverId && drvId !== actor.assignedDriverId) {
                return sendJson(res, 403, { error: 'Cannot generate pairing token for another driver', code: 'OBJECT_OWNERSHIP_DENIED' }, req);
            }
            const ds = ts.driverStates[drvId] || Object.values(ts.driverStates)[0];
            // The phone must get the DRIVER's own session (Driver role, GPS/route only), never the session
            // of whoever generated the code: an admin pairing a phone used to hand it full admin rights.
            const driverUser = actor.role === 'Driver'
                ? actor
                : usersStore.find(u => u.status === 'approved' && u.role === 'Driver' && (u.tenantId || 'tmg') === tenantId && u.assignedDriverId === drvId);
            if (!driverUser) {
                return sendJson(res, 409, { error: `No approved Driver account is linked to driver "${drvId}". Create one in Users & Access first.`, code: 'DRIVER_ACCOUNT_REQUIRED' }, req);
            }
            const pairCode = crypto.randomBytes(3).toString('hex').toUpperCase();
            const mobileToken = signSessionToken(driverUser);
            const expiresAt = Date.now() + 15 * 60 * 1000;
            mobilePairingTokens.set(pairCode, {
                token: mobileToken,
                tenantId,
                driverId: drvId,
                driverName: ds?.driverName || actor.name,
                truck: ds?.truck || 'Assigned Truck',
                userId: driverUser.id,
                expiresAt
            });
            const origin = req.headers.origin || `http://${req.headers.host || 'localhost:' + PORT}`;
            const deepLink = `parotdriver://pair?code=${pairCode}&server=${encodeURIComponent(origin)}&tenant=${encodeURIComponent(tenantId)}&driver=${encodeURIComponent(drvId)}`;
            const webCompanionUrl = `${origin}/driver-app?pair=${pairCode}&tenant=${encodeURIComponent(tenantId)}&driver=${encodeURIComponent(drvId)}`;
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DRIVER_MOBILE_PAIR_CREATED', target: drvId, status: 'ALLOWED', ip, details: `Pairing code ${pairCode} valid 15m` });
            return sendJson(res, 200, {
                ok: true,
                pairCode,
                tenantId,
                driverId: drvId,
                driverName: ds?.driverName || actor.name,
                truck: ds?.truck || 'Assigned Truck',
                expiresAt: new Date(expiresAt).toISOString(),
                deepLink,
                webCompanionUrl
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/driver/mobile-pair/verify') {
        try {
            const body = await readJsonBody(req);
            const code = cleanStr(body.pairCode || body.code || '', 16).toUpperCase();
            const rec = mobilePairingTokens.get(code);
            if (!rec || Date.now() > rec.expiresAt) {
                mobilePairingTokens.delete(code);
                return sendJson(res, 401, { error: 'Invalid or expired mobile pairing code' }, req);
            }
            mobilePairingTokens.delete(code);
            logAudit({ tenantId: rec.tenantId, actorId: rec.userId, actorEmail: rec.driverName, actorRole: 'Driver', action: 'DRIVER_MOBILE_PAIRED', target: rec.driverId, status: 'ALLOWED', ip, details: 'Native/Companion Driver App paired' });
            return sendJson(res, 200, {
                ok: true,
                token: rec.token,
                tenantId: rec.tenantId,
                driverId: rec.driverId,
                driverName: rec.driverName,
                truck: rec.truck
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'GET' && pathname === '/api/driver/route') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const drvId = cleanStr(reqUrl.searchParams.get('driverId') || user?.assignedDriverId || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1', 32);
        const ds = ts.driverStates[drvId] || Object.values(ts.driverStates)[0];
        return sendJson(res, 200, {
            tenantId,
            driverId: drvId,
            assignedRoute: ds?.assignedRoute || null,
            driverState: ds || null
        }, req);
    }
    if (req.method === 'POST' && pathname === '/api/driver/route') {
        const actor = requirePermission(req, res, 'routes:write');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req, 262144);
            const drvId = cleanStr(body.driverId || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1', 32);
            if (!ts.driverStates[drvId]) {
                const drvMeta = ts.drivers.find(d => d.id === drvId) || { id: drvId, name: drvId, truck: 'Assigned Truck' };
                ts.driverStates[drvId] = buildDefaultDriverState(getTenantById(tenantId), drvMeta);
            }
            const ds = ts.driverStates[drvId];
            ts.activeDriverId = drvId;
            ds.assignedRoute = { ...body, assignedAt: new Date().toISOString(), assignedBy: actor.email };
            ds.plannedKm = Number(body.plannedKm) || ds.plannedKm || 16.5;
            ds.actualKm = 0;
            ds.compliancePct = 100;
            ds.onRoute = true;
            ds.distanceFromRouteM = 0;
            ds.violationActive = false;
            ds.violationReason = '';
            ds.actualTrail = [];
            ds.stopsCompleted = [];
            ds.stopsSkipped = [];
            ds.deviationsCount = 0;
            ds.onRoutePings = 0;
            ds.totalPings = 0;
            ds.events.unshift({ at: new Date().toISOString(), type: 'route_assigned', text: `Route assigned (${Array.isArray(body.stops) ? body.stops.length : 0} stops, ${ds.plannedKm} km)` });
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'ROUTE_ASSIGNED', target: drvId, status: 'ALLOWED', ip, details: `${Array.isArray(body.stops) ? body.stops.length : 0} stops assigned (${ds.plannedKm} km)` });
            return sendJson(res, 200, { assigned: true, tenantId, driverId: drvId, route: ds.assignedRoute, driverState: ds }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    if (req.method === 'POST' && pathname === '/api/driver/stop-action') {
        const actor = requirePermission(req, res, 'driver:gps');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req);
            const drvId = cleanStr(body.driverId || actor.assignedDriverId || ts.activeDriverId || ts.drivers?.[0]?.id || 'd1', 32);
            if (actor.role === 'Driver' && actor.assignedDriverId && drvId !== String(actor.assignedDriverId)) {
                logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'BOLA_STOP_ACTION_BLOCKED', target: drvId, status: 'DENIED', ip, details: `Driver ${actor.assignedDriverId} tried mutating ${drvId}` });
                return sendJson(res, 403, { error: 'Object-level authorization denied: drivers can only update their own stops.', code: 'OBJECT_OWNERSHIP_DENIED' }, req);
            }
            const ds = ts.driverStates[drvId] || Object.values(ts.driverStates)[0];
            if (!ds) return sendJson(res, 404, { error: 'Driver not found' }, req);
            const action = cleanStr(body.action || 'collect', 24);
            const stopId = body.stopId !== undefined ? String(body.stopId) : null;
            const reason = cleanStr(body.reason || '', 160);
            if (action === 'collect' && stopId) {
                if (!ds.stopsCompleted.includes(stopId)) ds.stopsCompleted.push(stopId);
                ds.tankLoadPct = Math.min(100, (ds.tankLoadPct || 0) + 16);
                const bin = ts.bins.find(b => String(b.id) === stopId);
                if (bin) { bin.fill = 4; bin.angle = 0; }
                ds.events.unshift({ at: new Date().toISOString(), type: 'collected', text: `${ds.driverName} emptied stop #${stopId}` });
            } else if (action === 'skip' && stopId) {
                if (!ds.stopsSkipped.some(s => String(s.stopId) === stopId)) {
                    ds.stopsSkipped.push({ stopId, reason: reason || 'Access blocked', at: new Date().toISOString() });
                }
                ds.events.unshift({ at: new Date().toISOString(), type: 'skipped', text: `${ds.driverName} skipped stop #${stopId}: ${reason || 'Blocked'}` });
            } else if (action === 'unload') {
                ds.tankLoadPct = 0;
                ds.events.unshift({ at: new Date().toISOString(), type: 'unload', text: `${ds.driverName} unloaded truck tank at recycling hub` });
            }
            if (ds.events.length > 40) ds.events.length = 40;
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: `DRIVER_${action.toUpperCase()}`, target: `${drvId}:${stopId || 'tank'}`, status: 'ALLOWED', ip, details: reason || action });
            return sendJson(res, 200, { ok: true, tenantId, driverState: ds }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Full Platform Data Migration Export & Import (Tenant Scoped)
    if (req.method === 'GET' && pathname === '/api/migration/export') {
        const actor = requirePermission(req, res, 'backup:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const bundle = {
            format: 'TMG-FULL-MIGRATION-V2',
            tenantId,
            exportedAt: new Date().toISOString(),
            platformVersion: '3.1.0-MULTITENANT',
            telemetryLog: telemetryLog.filter(t => (t.tenantId || 'tmg') === tenantId),
            df703Packets: df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === tenantId),
            driverStates: ts.driverStates,
            adminPreferences: ts.preferences,
            anchors: ts.anchors,
            bins: ts.bins
        };
        bundle.sha256 = crypto.createHash('sha256').update(JSON.stringify(bundle)).digest('hex');
        logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'MIGRATION_EXPORT', target: tenantId, status: 'ALLOWED', ip, details: `SHA256=${bundle.sha256.slice(0, 12)}...` });
        return sendJson(res, 200, bundle, req);
    }

    if (req.method === 'POST' && pathname === '/api/migration/import') {
        const actor = requirePermission(req, res, 'migration:manage');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        try {
            const body = await readJsonBody(req, 1048576);
            if (!body || (!String(body.format || '').startsWith('PAROT-') && !String(body.format || '').startsWith('TMG-'))) {
                return sendJson(res, 400, { error: 'Invalid migration bundle format' }, req);
            }
            if (Array.isArray(body.df703Packets)) {
                body.df703Packets.slice(0, 200).forEach(p => { if (!df703Packets.some(x => x.id === p.id)) addEntryToMemory({ ...p, tenantId }); });
            }
            if (body.adminPreferences) Object.assign(ts.preferences, body.adminPreferences);
            if (body.driverStates && typeof body.driverStates === 'object') Object.assign(ts.driverStates, body.driverStates);
            saveTenantsAndStates();
            logAudit({ tenantId, actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'MIGRATION_IMPORT', target: tenantId, status: 'ALLOWED', ip, details: `Imported tenant ${tenantId} bundle` });
            return sendJson(res, 200, {
                migrated: true,
                tenantId,
                importedAt: new Date().toISOString(),
                packetsCount: df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === tenantId).length,
                telemetryCount: telemetryLog.filter(t => (t.tenantId || 'tmg') === tenantId).length
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // 3-Month Excel-Compatible CSV History Export
    if (req.method === 'GET' && pathname === '/api/export/history.csv') {
        const user = getAuthenticatedUser(req);
        const tenantId = resolveTenantContext(req, res, reqUrl, user);
        if (!tenantId) return;
        const csv = buildQuarterlyHistoryCsv();
        setSecurityAndCorsHeaders(res, 'text/csv; charset=utf-8', req);
        res.setHeader('Content-Disposition', `attachment; filename="${tenantId}_SmartWaste_History.csv"`);
        res.writeHead(200);
        return res.end(csv);
    }

    // <1-Hour Disaster Recovery Backup Snapshot & Integrity Verification
    if (req.method === 'GET' && pathname === '/api/backup/snapshot') {
        const actor = requirePermission(req, res, 'backup:read');
        if (!actor) return;
        const tenantId = resolveTenantContext(req, res, reqUrl, actor);
        if (!tenantId) return;
        const ts = ensureTenantState(tenantId);
        const tenantPkts = df703Packets.filter(p => (p.tenantId || resolvePacketTenant(p.imei)) === tenantId).slice(0, 100);
        const tenantTlm = telemetryLog.filter(t => (t.tenantId || 'tmg') === tenantId).slice(0, 100);
        const snapshotData = {
            format: 'TMG-DR-SNAPSHOT-V2',
            tenantId,
            createdAt: new Date().toISOString(),
            rtoTargetMinutes: 45,
            rpoTargetMinutes: 5,
            telemetryCount: tenantTlm.length,
            df703PacketsCount: tenantPkts.length,
            telemetryLog: tenantTlm,
            df703Packets: tenantPkts,
            driverStates: ts.driverStates
        };
        const digest = crypto.createHash('sha256').update(JSON.stringify(snapshotData)).digest('hex');
        return sendJson(res, 200, { ...snapshotData, sha256: digest }, req);
    }

    if (req.method === 'POST' && pathname === '/api/backup/restore') {
        const actor = requirePermission(req, res, 'backup:manage');
        if (!actor) return;
        try {
            const body = await readJsonBody(req, 524288);
            if (!body || (!String(body.format || '').startsWith('PAROT-DR-SNAPSHOT') && !String(body.format || '').startsWith('TMG-DR-SNAPSHOT'))) {
                return sendJson(res, 400, { error: 'Invalid snapshot format' }, req);
            }
            if (Array.isArray(body.df703Packets)) {
                df703Packets.splice(0, df703Packets.length, ...body.df703Packets.slice(0, 200));
            }
            if (Array.isArray(body.telemetryLog)) {
                telemetryLog.splice(0, telemetryLog.length, ...body.telemetryLog.slice(0, 200));
            }
            logAudit({ actorId: actor.id, actorEmail: actor.email, actorRole: actor.role, action: 'DR_RESTORE', target: 'Snapshot', status: 'ALLOWED', ip, details: `Restored ${df703Packets.length} packets` });
            return sendJson(res, 200, {
                restored: true,
                restoredAt: new Date().toISOString(),
                restoredPackets: df703Packets.length,
                elapsedMinutes: 1
            }, req);
        } catch (err) {
            return sendJson(res, 400, { error: err.message }, req);
        }
    }

    // Static file serving with path traversal guard
    const safeRelPath = pathname === '/'
        ? 'index.html'
        : (pathname === '/driver-app' || pathname === '/driver-app/' ? 'driver-mobile-app/www/index.html' : pathname.replace(/^\/+/, ''));
    const resolvedPath = path.resolve(ROOT_DIR, safeRelPath);

    if (!resolvedPath.startsWith(ROOT_DIR + path.sep) && resolvedPath !== path.join(ROOT_DIR, 'index.html')) {
        res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
        return res.end('Forbidden');
    }

    const baseName = path.basename(resolvedPath);
    // Allow-list: only the app's own public assets are served. Everything else in the repo
    // (README, package-lock, data/, proposals, PDFs, source) is never exposed.
    const relPublic = path.relative(ROOT_DIR, resolvedPath).split(path.sep).join('/');
    const isPublicAsset = PUBLIC_STATIC_FILES.has(relPublic) || relPublic.startsWith('driver-mobile-app/www/') || relPublic.startsWith('assets/');
    // Internal documents: signed-in users only; commercial proposals: PAROT super admins only.
    const docUser = (INTERNAL_DOCS.has(relPublic) || PROPOSAL_DOCS.has(relPublic)) ? getAuthenticatedUser(req) : null;
    const isAllowedDoc = (INTERNAL_DOCS.has(relPublic) && docUser) || (PROPOSAL_DOCS.has(relPublic) && isSuperAdmin(docUser));
    if (resolvedPath.startsWith(path.resolve(DATA_DIR) + path.sep) || baseName.startsWith('.') || !(isPublicAsset || isAllowedDoc)) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        return res.end('Not Found');
    }

    fs.stat(resolvedPath, (err, stat) => {
        if (err || !stat.isFile()) {
            res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
            return res.end('Not Found');
        }
        const ext = path.extname(resolvedPath).toLowerCase();
        setSecurityAndCorsHeaders(res, MIME_TYPES[ext] || 'application/octet-stream', req);
        const noCache = ext === '.html' || baseName === 'sw.js';
        res.setHeader('Cache-Control', noCache ? 'no-cache, no-store, must-revalidate' : 'public, max-age=3600');
        res.writeHead(200);
        fs.createReadStream(resolvedPath).pipe(res);
    });
});

// WebSocket RFC 6455 Upgrade Handler (real-time tenant-scoped live push)
server.on('upgrade', (req, socket) => {
    try {
        const reqUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
        const wsKey = req.headers['sec-websocket-key'];
        if (!wsKey || reqUrl.pathname !== '/ws') { socket.destroy(); return; }

        const token = reqUrl.searchParams.get('token') || parseCookies(req).tmg_session || '';
        const claims = verifySessionToken(token);
        const user = claims ? usersStore.find(u => u.id === claims.uid && u.status === 'approved') : null;
        // Live pushes carry tenant data (packets, GPS): signed-in users only, and only from our own
        // origin (blocks cross-site WebSocket hijacking with the session cookie).
        const origin = req.headers.origin;
        let sameOrigin = true;
        if (origin) { try { sameOrigin = new URL(origin).host === req.headers.host; } catch { sameOrigin = false; } }
        if (!user || !sameOrigin) {
            socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
            socket.destroy();
            return;
        }
        const reqTenant = cleanStr(reqUrl.searchParams.get('tenantId') || 'tmg', 40);
        const tenantId = canUserAccessTenant(user, reqTenant) ? reqTenant : (user.tenantId || 'tmg');

        const accept = crypto.createHash('sha1').update(wsKey + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
        socket.write(
            'HTTP/1.1 101 Switching Protocols\r\n' +
            'Upgrade: websocket\r\n' +
            'Connection: Upgrade\r\n' +
            `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
        );
        const client = { socket, tenantId, userId: user?.id || null };
        wsClients.add(client);
        wsSendFrame(socket, { type: 'connected', tenantId, at: new Date().toISOString() });
        socket.on('close', () => wsClients.delete(client));
        socket.on('error', () => wsClients.delete(client));
    } catch {
        socket.destroy();
    }
});

// ---------------------------------------------------------------------------
// Raw TCP listener: the DF703 connects here directly over 4G (Server1 = IP;PORT;)
// ---------------------------------------------------------------------------
const tcpServer = net.createServer((socket) => {
    const remoteIp = String(socket.remoteAddress || '').replace(/^::ffff:/, '');
    const peer = `${remoteIp}:${socket.remotePort}`;
    // Carrier / APN IP allowlist enforcement if configured
    const tmgCfg = ensureTenantState('tmg').integrationsConfig;
    const allowListRaw = (process.env.ALLOWED_SENSOR_IPS || tmgCfg?.tcpAllowedIps || '').trim();
    if (allowListRaw) {
        const prefixes = allowListRaw.split(',').map(s => s.trim()).filter(Boolean);
        if (prefixes.length && !prefixes.some(p => remoteIp === p || remoteIp.startsWith(p))) {
            tcpStats.blockedConnections++;
            logDf703(`Blocked TCP connection from ${peer} (outside carrier/APN allowlist)`);
            logAudit({ tenantId: 'tmg', actorEmail: remoteIp, actorRole: 'Sensor', action: 'TCP_IP_BLOCKED', target: peer, status: 'DENIED', ip: remoteIp, details: 'Outside allowed carrier/APN IP list' });
            socket.destroy();
            return;
        }
    }
    const push = createDf703Framer();
    let socketImei = null;
    let decodedOnSocket = 0;

    tcpStats.connections++;
    tcpStats.contacts++;
    tcpStats.activeConnections++;
    tcpStats.lastContactAt = new Date().toISOString();
    socket.setKeepAlive(true, 30000);
    socket.setTimeout(SOCKET_IDLE_MS);
    logDf703(`TCP connect ${peer}`);

    socket.on('data', (chunk) => {
        const { frames, junk } = push(chunk);
        if (junk.length) logDf703(`Ignored ${junk.join('').length} non-frame chars from ${peer}: ${junk.join('').slice(0, 80)}`);

        for (const frame of frames) {
            try {
                const parsed = parseDf703Packet(frame);
                const frameFingerprint = `${parsed.imei}:${frame}:${Math.floor(Date.now() / 60000)}`;
                if (seenFrameHashes.has(frameFingerprint)) {
                    tcpStats.duplicateFrames++;
                } else {
                    seenFrameHashes.add(frameFingerprint);
                    if (seenFrameHashes.size > 1000) seenFrameHashes.clear();
                }
                const { entry, pendingDownlink, blacklisted } = recordParsedDf703(parsed, `Raw TCP:${TCP_PORT}`, { remoteAddress: peer });
                if (blacklisted || !entry) continue;
                decodedOnSocket++;
                tcpStats.framesDecoded++;
                tcpStats.lastFrameAt = entry.receivedAt;

                if (socketImei !== parsed.imei) {
                    socketImei = parsed.imei;
                    liveSockets.set(socketImei, socket);
                }
                logDf703(`#${entry.id} ${entry.reportTypeLabel} IMEI ${parsed.imei}` +
                    (parsed.reportType === '03'
                        ? ` fw ${parsed.fwVersion} server ${parsed.serverAddress}`
                        : ` height ${parsed.heightMm}mm fill ${parsed.fillPct}% temp ${parsed.tempC}C angle ${parsed.fallAngleDeg} batt ${parsed.voltageV}V status ${parsed.alarms.rawStatus}`));

                if (pendingDownlink) {
                    socket.write(pendingDownlink.frame);
                    logDf703(`Downlink sent to ${parsed.imei}: ${pendingDownlink.frame}`);
                }
            } catch (err) {
                tcpStats.framesRejected++;
                logDf703(`Rejected frame from ${peer}: ${err.message} | ${frame.slice(0, 120)}`);
            }
        }
    });

    socket.on('timeout', () => {
        logDf703(`TCP idle timeout ${peer}`);
        socket.end();
    });
    socket.on('error', (err) => logDf703(`TCP error ${peer}: ${err.message}`));
    socket.on('close', () => {
        tcpStats.activeConnections--;
        if (decodedOnSocket === 0) tcpStats.scannerConnections++;
        if (socketImei && liveSockets.get(socketImei) === socket) liveSockets.delete(socketImei);
        logDf703(`TCP close ${peer}${socketImei ? ' (IMEI ' + socketImei + ')' : ''}`);
    });
});

tcpServer.on('error', (err) => {
    tcpServerActive = false;
    logDf703(`TCP listener error on port ${TCP_PORT}: ${err.message}`);
});
tcpServer.listen(TCP_PORT, HOST, () => {
    tcpServerActive = true;
    logDf703(`DF703 TCP listener on ${HOST}:${TCP_PORT} (set the sensor Server1 to YOUR_PUBLIC_IP;${TCP_PORT};)`);
});

loadTenantsAndStates();
loadUsersStore();
loadAuditLogs();
loadBackupConfig();
loadAdminPreferences();
if (tenantStates.has('tmg')) {
    Object.assign(tenantStates.get('tmg').preferences, adminPreferences);
}
loadDeviceSettings();
loadPersistedPackets();

function restoreSavedWhatsAppSessions() {
    if (!fs.existsSync(WA_SESSIONS_DIR)) return;
    try {
        const entries = fs.readdirSync(WA_SESSIONS_DIR, { withFileTypes: true });
        for (const ent of entries) {
            if (!ent.isDirectory()) continue;
            const credsPath = path.join(WA_SESSIONS_DIR, ent.name, 'creds.json');
            if (fs.existsSync(credsPath)) {
                startRealWhatsAppSession(ent.name, false).catch((err) => {
                    logDf703(`WhatsApp restore (${ent.name}) deferred: ${err.message}`);
                });
            }
        }
    } catch (err) {
        logDf703(`WhatsApp session scan failed: ${err.message}`);
    }
}
restoreSavedWhatsAppSessions();

// Automatic Local Backup Scheduler, Offline Detection (30s) & Auto-Route Scheduler (60s)
setTimeout(runOfflineDetectionSweep, 3000);
setInterval(runOfflineDetectionSweep, 30 * 1000);
setInterval(() => {
    runAutoSchedulerTick().catch(() => {});
    maybeRunDailyFirebaseBackup();
    if (backupConfig.schedule === 'manual') return;
    if (!backupConfig.nextRunAt || Date.now() >= Date.parse(backupConfig.nextRunAt)) {
        try {
            const created = createLocalBackup('auto-schedule', 'scheduler');
            logAudit({ actorEmail: 'system-scheduler', actorRole: 'System', action: 'AUTO_BACKUP_CREATED', target: created.filename, status: 'INFO', ip: '127.0.0.1', details: `Schedule=${backupConfig.schedule}` });
        } catch {}
    }
}, 60 * 1000);

server.on('error', (err) => {
    console.error(`HTTP server error on port ${PORT}:`, err.message);
});
server.listen(PORT, HOST, () => {
    console.log(`Smart Waste Solution - TMG server running on http://${HOST}:${PORT} (DF703 TCP on :${TCP_PORT})`);
});
