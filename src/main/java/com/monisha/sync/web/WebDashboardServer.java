package com.monisha.sync.web;

import com.monisha.sync.config.SyncConfig;
import com.monisha.sync.engine.SyncEngine;
import com.monisha.sync.engine.SyncResult;
import com.monisha.sync.state.FileState;
import com.monisha.sync.state.SyncStateStore;
import com.monisha.sync.state.SyncStatus;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Embedded HTTP Web Dashboard & REST API server built on Java 21's HttpServer
 * and Virtual Threads (zero external web framework dependencies).
 */
public class WebDashboardServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WebDashboardServer.class);

    private final int configuredPort;
    private final SyncConfig config;
    private final SyncEngine engine;
    private final SyncStateStore stateStore;
    private final boolean mockMode;

    private HttpServer server;
    private ExecutorService executor;

    public WebDashboardServer(int port,
                              SyncConfig config,
                              SyncEngine engine,
                              SyncStateStore stateStore,
                              boolean mockMode) {
        this.configuredPort = port;
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore must not be null");
        this.mockMode = mockMode;
    }

    public synchronized void start() throws IOException {
        if (server != null) {
            return;
        }
        server = HttpServer.create(new InetSocketAddress(configuredPort), 0);
        executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);

        server.createContext("/", this::handleRoot);
        server.createContext("/api/status", this::handleStatus);
        server.createContext("/api/search", this::handleSearch);
        server.createContext("/api/sync", this::handleSync);

        server.start();
        log.info("JCloudSync Web Dashboard started at http://localhost:{}", getPort());
    }

    public int getPort() {
        return server != null ? server.getAddress().getPort() : configuredPort;
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(1);
            server = null;
        }
        if (executor != null) {
            executor.close();
            executor = null;
        }
        log.info("JCloudSync Web Dashboard stopped.");
    }

    private void handleRoot(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }
        if (!"/".equals(exchange.getRequestURI().getPath())) {
            sendJson(exchange, 404, "{\"error\":\"Not Found\"}");
            return;
        }
        sendResponse(exchange, 200, "text/html; charset=UTF-8", DASHBOARD_HTML.getBytes(StandardCharsets.UTF_8));
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) return;
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }

        try {
            List<FileState> files = stateStore.getAll();
            long synced = files.stream().filter(f -> f.syncStatus() == SyncStatus.SYNCED).count();
            long pending = files.stream().filter(f -> f.syncStatus() == SyncStatus.PENDING).count();
            long conflicts = files.stream().filter(f -> f.syncStatus() == SyncStatus.CONFLICT).count();

            SyncResult lastSync = engine.getLastSyncResult();
            int lastErrors = lastSync != null ? lastSync.errors().size() : 0;
            Instant lastTs = engine.getLastSyncTimestamp();

            StringBuilder json = new StringBuilder(1024);
            json.append("{");
            json.append("\"config\":{");
            json.append("\"watchDirectory\":").append(jsonString(config.getWatchDirectory())).append(",");
            json.append("\"s3Bucket\":").append(jsonString(config.getS3Bucket())).append(",");
            json.append("\"s3Region\":").append(jsonString(config.getS3Region())).append(",");
            json.append("\"s3EndpointOverride\":").append(jsonString(config.getS3EndpointOverride())).append(",");
            json.append("\"cloudTarget\":").append(jsonString(resolveCloudTarget())).append(",");
            json.append("\"conflictStrategy\":").append(jsonString(config.getConflictStrategy())).append(",");
            json.append("\"aiIndexingEnabled\":").append(config.isAiIndexingEnabled()).append(",");
            json.append("\"debounceMs\":").append(config.getDebounceMs()).append(",");
            json.append("\"dashboardPort\":").append(getPort()).append(",");
            json.append("\"metricsPort\":").append(config.getMetricsPort()).append(",");
            json.append("\"mockMode\":").append(mockMode);
            json.append("},");

            json.append("\"metrics\":{");
            json.append("\"totalTracked\":").append(files.size()).append(",");
            json.append("\"synced\":").append(synced).append(",");
            json.append("\"pending\":").append(pending).append(",");
            json.append("\"conflicts\":").append(conflicts).append(",");
            json.append("\"errors\":").append(lastErrors).append(",");
            json.append("\"lastSyncTimestamp\":").append(lastTs != null ? jsonString(lastTs.toString()) : "null");
            json.append("},");

            json.append("\"files\":");
            appendFilesJsonArray(json, files);
            json.append("}");

            sendJson(exchange, 200, json.toString());
        } catch (Exception e) {
            log.error("Dashboard /api/status error", e);
            sendJson(exchange, 500, "{\"error\":" + jsonString(e.getMessage()) + "}");
        }
    }

    private void handleSearch(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) return;
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }

        try {
            String query = extractQueryParam(exchange.getRequestURI().getRawQuery(), "q");
            List<FileState> matches = stateStore.search(query);

            StringBuilder json = new StringBuilder(512);
            json.append("{");
            json.append("\"query\":").append(jsonString(query != null ? query : "")).append(",");
            json.append("\"totalMatches\":").append(matches.size()).append(",");
            json.append("\"cloudTarget\":").append(jsonString(resolveCloudTarget())).append(",");
            json.append("\"files\":");
            appendFilesJsonArray(json, matches);
            json.append("}");

            sendJson(exchange, 200, json.toString());
        } catch (Exception e) {
            log.error("Dashboard /api/search error", e);
            sendJson(exchange, 500, "{\"error\":" + jsonString(e.getMessage()) + "}");
        }
    }

    private void handleSync(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) return;
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method Not Allowed. Use POST.\"}");
            return;
        }

        try {
            SyncResult result = engine.reconcile();
            StringBuilder json = new StringBuilder(512);
            json.append("{");
            json.append("\"successful\":").append(result.isSuccessful()).append(",");
            json.append("\"totalProcessed\":").append(result.totalProcessed()).append(",");
            json.append("\"uploadedCount\":").append(result.uploadedCount()).append(",");
            json.append("\"downloadedCount\":").append(result.downloadedCount()).append(",");
            json.append("\"skippedCount\":").append(result.skippedCount()).append(",");
            json.append("\"conflictsResolvedCount\":").append(result.conflictsResolvedCount()).append(",");
            json.append("\"deletedLocalCount\":").append(result.deletedLocalCount()).append(",");
            json.append("\"deletedRemoteCount\":").append(result.deletedRemoteCount()).append(",");
            json.append("\"errorCount\":").append(result.errors().size()).append(",");
            json.append("\"uploaded\":").append(jsonStringArray(result.uploaded())).append(",");
            json.append("\"downloaded\":").append(jsonStringArray(result.downloaded())).append(",");
            json.append("\"skipped\":").append(jsonStringArray(result.skipped())).append(",");
            json.append("\"conflicts\":").append(jsonStringArray(result.conflicts())).append(",");
            json.append("\"deletedLocal\":").append(jsonStringArray(result.deletedLocal())).append(",");
            json.append("\"deletedRemote\":").append(jsonStringArray(result.deletedRemote())).append(",");
            json.append("\"errors\":").append(jsonStringArray(result.errors()));
            json.append("}");

            sendJson(exchange, 200, json.toString());
        } catch (Exception e) {
            log.error("Dashboard /api/sync error", e);
            sendJson(exchange, 500, "{\"error\":" + jsonString(e.getMessage()) + "}");
        }
    }

    private boolean handleCorsPreflight(HttpExchange exchange) throws IOException {
        exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().add("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        exchange.getResponseHeaders().add("Access-Control-Allow-Headers", "Content-Type");
        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
            return true;
        }
        return false;
    }

    private void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        sendResponse(exchange, status, "application/json; charset=UTF-8", json.getBytes(StandardCharsets.UTF_8));
    }

    private void sendResponse(HttpExchange exchange, int status, String contentType, byte[] body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
        }
    }

    private String resolveCloudTarget() {
        if (mockMode) {
            return "LocalMockBucket (offline)";
        }
        String bucket = config.getS3Bucket() != null ? config.getS3Bucket() : "jcloud-sync-dev";
        return "s3://" + bucket;
    }

    private static String extractQueryParam(String rawQuery, String key) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return "";
        }
        for (String pair : rawQuery.split("&")) {
            int idx = pair.indexOf('=');
            String paramName = idx >= 0 ? pair.substring(0, idx) : pair;
            if (key.equals(URLDecoder.decode(paramName, StandardCharsets.UTF_8))) {
                String value = idx >= 0 ? pair.substring(idx + 1) : "";
                return URLDecoder.decode(value, StandardCharsets.UTF_8);
            }
        }
        return "";
    }

    private static void appendFilesJsonArray(StringBuilder json, List<FileState> files) {
        json.append("[");
        for (int i = 0; i < files.size(); i++) {
            if (i > 0) json.append(",");
            FileState f = files.get(i);
            json.append("{");
            json.append("\"relativePath\":").append(jsonString(f.relativePath())).append(",");
            json.append("\"sizeBytes\":").append(f.fileSize()).append(",");
            json.append("\"sha256Hash\":").append(jsonString(f.sha256Hash())).append(",");
            json.append("\"lastModifiedEpoch\":").append(f.lastModifiedEpoch()).append(",");
            json.append("\"syncStatus\":").append(jsonString(f.syncStatus().name())).append(",");
            json.append("\"aiSummary\":").append(jsonString(f.summary())).append(",");
            json.append("\"aiTags\":").append(jsonStringArray(f.tags()));
            json.append("}");
        }
        json.append("]");
    }

    private static String jsonStringArray(List<String> items) {
        if (items == null || items.isEmpty()) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) sb.append(",");
            sb.append(jsonString(items.get(i)));
        }
        sb.append("]");
        return sb.toString();
    }

    private static String jsonString(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 4);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    private static final String DASHBOARD_HTML = """
            <!DOCTYPE html>
            <html lang="en" data-theme="dark">
            <head>
              <meta charset="UTF-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1.0" />
              <title>JCloudSync — Enterprise Cloud Sync Dashboard</title>
              <style>
                :root {
                  --bg: #0b1120;
                  --bg-elevated: #111827;
                  --bg-card: #162033;
                  --bg-hover: #1e293b;
                  --border: #263248;
                  --text: #f1f5f9;
                  --text-muted: #94a3b8;
                  --accent: #38bdf8;
                  --accent-strong: #0284c7;
                  --emerald: #10b981;
                  --emerald-bg: rgba(16, 185, 129, 0.14);
                  --amber: #f59e0b;
                  --amber-bg: rgba(245, 158, 11, 0.14);
                  --rose: #f43f5e;
                  --rose-bg: rgba(244, 63, 94, 0.14);
                  --tag-bg: rgba(56, 189, 248, 0.12);
                  --tag-text: #7dd3fc;
                  --shadow: 0 10px 30px rgba(2, 6, 23, 0.45);
                }
                [data-theme="light"] {
                  --bg: #f8fafc;
                  --bg-elevated: #ffffff;
                  --bg-card: #ffffff;
                  --bg-hover: #f1f5f9;
                  --border: #e2e8f0;
                  --text: #0f172a;
                  --text-muted: #64748b;
                  --accent: #0284c7;
                  --accent-strong: #0369a1;
                  --emerald: #059669;
                  --emerald-bg: rgba(16, 185, 129, 0.12);
                  --amber: #d97706;
                  --amber-bg: rgba(245, 158, 11, 0.12);
                  --rose: #e11d48;
                  --rose-bg: rgba(244, 63, 94, 0.12);
                  --tag-bg: rgba(2, 132, 199, 0.1);
                  --tag-text: #0369a1;
                  --shadow: 0 4px 20px rgba(15, 23, 42, 0.06);
                }
                * { box-sizing: border-box; margin: 0; padding: 0; }
                body {
                  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
                  background: var(--bg);
                  color: var(--text);
                  line-height: 1.5;
                  min-height: 100vh;
                  transition: background 0.2s ease, color 0.2s ease;
                }
                .container { max-width: 1320px; margin: 0 auto; padding: 24px 24px 48px; }
                header {
                  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
                  gap: 16px; padding-bottom: 20px; margin-bottom: 24px;
                  border-bottom: 1px solid var(--border);
                }
                .brand { display: flex; align-items: center; gap: 14px; }
                .logo {
                  width: 44px; height: 44px; border-radius: 12px;
                  background: linear-gradient(135deg, #0ea5e9, #6366f1);
                  display: flex; align-items: center; justify-content: center;
                  font-weight: 800; font-size: 18px; color: #fff; box-shadow: var(--shadow);
                }
                .brand h1 { font-size: 20px; font-weight: 700; letter-spacing: -0.02em; }
                .brand p { font-size: 13px; color: var(--text-muted); display: flex; align-items: center; gap: 8px; }
                .pulse-dot {
                  width: 8px; height: 8px; border-radius: 50%; background: var(--emerald);
                  display: inline-block; box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7);
                  animation: pulse 2s infinite;
                }
                @keyframes pulse {
                  0% { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7); }
                  70% { box-shadow: 0 0 0 7px rgba(16, 185, 129, 0); }
                  100% { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
                }
                .header-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
                button, .btn-link {
                  border: 1px solid var(--border); background: var(--bg-card); color: var(--text);
                  padding: 9px 15px; border-radius: 10px; font-size: 13px; font-weight: 600;
                  cursor: pointer; display: inline-flex; align-items: center; gap: 7px;
                  text-decoration: none; transition: all 0.15s ease;
                }
                button:hover, .btn-link:hover { background: var(--bg-hover); border-color: var(--accent); }
                button.primary {
                  background: linear-gradient(135deg, #0ea5e9, #2563eb);
                  color: #fff; border: none; box-shadow: 0 4px 14px rgba(37, 99, 235, 0.35);
                }
                button.primary:hover { filter: brightness(1.08); }
                button:disabled { opacity: 0.6; cursor: not-allowed; }
                .stats-grid {
                  display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
                  gap: 16px; margin-bottom: 24px;
                }
                .stat-card {
                  background: var(--bg-card); border: 1px solid var(--border);
                  border-radius: 14px; padding: 18px 20px; box-shadow: var(--shadow);
                }
                .stat-label { font-size: 12px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.05em; color: var(--text-muted); margin-bottom: 8px; }
                .stat-value { font-size: 24px; font-weight: 700; letter-spacing: -0.02em; word-break: break-word; }
                .stat-sub { font-size: 12px; color: var(--text-muted); margin-top: 6px; }
                .toolbar {
                  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
                  gap: 12px; margin-bottom: 16px;
                }
                .search-box {
                  position: relative; flex: 1; min-width: 260px; max-width: 560px; display: flex; gap: 8px;
                }
                .search-box input {
                  width: 100%; padding: 10px 14px; border-radius: 10px;
                  border: 1px solid var(--border); background: var(--bg-card); color: var(--text);
                  font-size: 14px; outline: none; transition: border-color 0.15s ease;
                }
                .search-box input:focus { border-color: var(--accent); }
                .refresh-meta { font-size: 12px; color: var(--text-muted); display: flex; align-items: center; gap: 10px; }
                .toast {
                  display: none; padding: 12px 16px; border-radius: 10px; margin-bottom: 16px;
                  border: 1px solid var(--border); background: var(--bg-card); font-size: 13px;
                }
                .toast.visible { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
                .toast.ok { border-color: var(--emerald); background: var(--emerald-bg); }
                .toast.err { border-color: var(--rose); background: var(--rose-bg); }
                .table-card {
                  background: var(--bg-card); border: 1px solid var(--border);
                  border-radius: 14px; overflow: hidden; box-shadow: var(--shadow);
                }
                .table-scroll { overflow-x: auto; }
                table { width: 100%; border-collapse: collapse; text-align: left; font-size: 13.5px; }
                thead { background: var(--bg-elevated); border-bottom: 1px solid var(--border); }
                th {
                  padding: 13px 16px; font-size: 11.5px; font-weight: 700;
                  text-transform: uppercase; letter-spacing: 0.05em; color: var(--text-muted);
                }
                td { padding: 14px 16px; border-bottom: 1px solid var(--border); vertical-align: top; }
                tbody tr:last-child td { border-bottom: none; }
                tbody tr:hover { background: var(--bg-hover); }
                .file-name { font-weight: 600; color: var(--text); word-break: break-word; }
                .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-size: 12px; }
                .hash-pill {
                  background: var(--bg-elevated); border: 1px solid var(--border);
                  padding: 3px 8px; border-radius: 6px; color: var(--text-muted);
                  display: inline-block; cursor: pointer;
                }
                .badge {
                  display: inline-flex; align-items: center; gap: 5px;
                  padding: 3px 9px; border-radius: 999px; font-size: 11.5px; font-weight: 700;
                }
                .badge-SYNCED { background: var(--emerald-bg); color: var(--emerald); }
                .badge-PENDING { background: var(--amber-bg); color: var(--amber); }
                .badge-CONFLICT { background: var(--rose-bg); color: var(--rose); }
                .tags { display: flex; flex-wrap: wrap; gap: 6px; }
                .tag {
                  background: var(--tag-bg); color: var(--tag-text);
                  padding: 2px 9px; border-radius: 999px; font-size: 11.5px; font-weight: 600;
                  cursor: pointer; border: 1px solid transparent;
                }
                .tag:hover { border-color: var(--accent); }
                .summary-cell { max-width: 360px; color: var(--text-muted); font-size: 13px; }
                .empty-state { text-align: center; padding: 48px 20px; color: var(--text-muted); }
              </style>
            </head>
            <body>
              <div class="container">
                <header>
                  <div class="brand">
                    <div class="logo">JC</div>
                    <div>
                      <h1>JCloudSync Dashboard</h1>
                      <p>
                        <span class="pulse-dot"></span>
                        <span id="subtitle">Java 21 Virtual Threads • SQLite WAL • S3/MinIO</span>
                      </p>
                    </div>
                  </div>
                  <div class="header-actions">
                    <a id="minioLink" class="btn-link" href="http://localhost:9001" target="_blank" rel="noopener">MinIO Console ↗</a>
                    <button id="themeBtn" type="button" onclick="toggleTheme()">☀️ Light Mode</button>
                    <button id="syncBtn" class="primary" type="button" onclick="triggerSync()">⟳ Sync Now</button>
                  </div>
                </header>

                <section class="stats-grid">
                  <div class="stat-card">
                    <div class="stat-label">Total Tracked Files</div>
                    <div class="stat-value" id="statTotal">0</div>
                    <div class="stat-sub" id="statWatchDir">Watching directory...</div>
                  </div>
                  <div class="stat-card">
                    <div class="stat-label">Synced / Conflicts</div>
                    <div class="stat-value">
                      <span id="statSynced" style="color: var(--emerald)">0</span>
                      <span style="color: var(--text-muted); font-size: 18px;"> / </span>
                      <span id="statConflicts" style="color: var(--rose)">0</span>
                    </div>
                    <div class="stat-sub" id="statErrors">0 errors</div>
                  </div>
                  <div class="stat-card">
                    <div class="stat-label">Cloud Target</div>
                    <div class="stat-value" id="statTarget" style="font-size: 18px;">s3://jcloud-sync-dev</div>
                    <div class="stat-sub" id="statEndpoint">Endpoint: checking...</div>
                  </div>
                  <div class="stat-card">
                    <div class="stat-label">Conflict Strategy</div>
                    <div class="stat-value" id="statStrategy" style="font-size: 19px;">KEEP_BOTH</div>
                    <div class="stat-sub" id="statDebounce">Debounce: 500 ms</div>
                  </div>
                  <div class="stat-card">
                    <div class="stat-label">AI Indexing</div>
                    <div class="stat-value" id="statAi" style="font-size: 19px;">CHECKING</div>
                    <div class="stat-sub">Semantic summary &amp; tags</div>
                  </div>
                </section>

                <div id="syncToast" class="toast">
                  <span id="toastMessage"></span>
                  <button type="button" onclick="hideToast()" style="padding: 4px 8px; font-size: 12px;">Dismiss</button>
                </div>

                <div class="toolbar">
                  <div class="search-box">
                    <input id="searchInput" type="search" placeholder="Search by keyword or AI tag..." oninput="onSearchInput()" />
                    <button type="button" onclick="clearSearch()">Clear</button>
                  </div>
                  <div class="refresh-meta">
                    <label style="display:flex; align-items:center; gap:6px; cursor:pointer;">
                      <input type="checkbox" id="autoRefreshToggle" checked /> Auto-refresh (3s)
                    </label>
                    <span id="lastUpdated">Updated: —</span>
                  </div>
                </div>

                <div class="table-card">
                  <div class="table-scroll">
                    <table>
                      <thead>
                        <tr>
                          <th>File Name</th>
                          <th>Size</th>
                          <th>Sync Status</th>
                          <th>SHA-256 Fingerprint</th>
                          <th>AI Summary</th>
                          <th>AI Tags</th>
                        </tr>
                      </thead>
                      <tbody id="filesTableBody">
                        <tr><td colspan="6" class="empty-state">Loading tracked files...</td></tr>
                      </tbody>
                    </table>
                  </div>
                </div>
              </div>

              <script>
                let currentQuery = "";
                let searchTimer = null;

                function applySavedTheme() {
                  const saved = localStorage.getItem("jcloud-theme") || "dark";
                  document.documentElement.setAttribute("data-theme", saved);
                  document.getElementById("themeBtn").textContent = saved === "dark" ? "☀️ Light Mode" : "🌙 Dark Mode";
                }

                function toggleTheme() {
                  const current = document.documentElement.getAttribute("data-theme");
                  const next = current === "dark" ? "light" : "dark";
                  document.documentElement.setAttribute("data-theme", next);
                  localStorage.setItem("jcloud-theme", next);
                  document.getElementById("themeBtn").textContent = next === "dark" ? "☀️ Light Mode" : "🌙 Dark Mode";
                }

                function formatBytes(bytes) {
                  if (bytes == null || bytes < 1024) return (bytes || 0) + " B";
                  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KB";
                  return (bytes / (1024 * 1024)).toFixed(1) + " MB";
                }

                function escapeHtml(str) {
                  if (!str) return "";
                  return String(str)
                    .replace(/&/g, "&amp;")
                    .replace(/</g, "&lt;")
                    .replace(/>/g, "&gt;")
                    .replace(/"/g, "&quot;");
                }

                function renderFiles(files) {
                  const tbody = document.getElementById("filesTableBody");
                  if (!files || files.length === 0) {
                    const msg = currentQuery
                      ? `No documents matching "${escapeHtml(currentQuery)}".`
                      : "No files tracked yet. Drop a file into ./sync-folder or click Sync Now.";
                    tbody.innerHTML = `<tr><td colspan="6" class="empty-state">${msg}</td></tr>`;
                    return;
                  }

                  tbody.innerHTML = files.map(f => {
                    const shortHash = f.sha256Hash ? f.sha256Hash.substring(0, 12) + "..." : "-";
                    const tagsHtml = (f.aiTags && f.aiTags.length)
                      ? f.aiTags.map(t => `<span class="tag" onclick="filterByTag('${escapeHtml(t)}')">#${escapeHtml(t)}</span>`).join("")
                      : `<span style="color:var(--text-muted); font-size:12px;">—</span>`;
                    const summaryHtml = f.aiSummary
                      ? escapeHtml(f.aiSummary)
                      : `<span style="opacity:0.6;">No summary indexed</span>`;
                    return `
                      <tr>
                        <td class="file-name">${escapeHtml(f.relativePath)}</td>
                        <td class="mono">${formatBytes(f.sizeBytes)}</td>
                        <td><span class="badge badge-${escapeHtml(f.syncStatus)}">${escapeHtml(f.syncStatus)}</span></td>
                        <td><span class="mono hash-pill" title="${escapeHtml(f.sha256Hash)}">${escapeHtml(shortHash)}</span></td>
                        <td class="summary-cell">${summaryHtml}</td>
                        <td><div class="tags">${tagsHtml}</div></td>
                      </tr>
                    `;
                  }).join("");
                }

                async function refreshData() {
                  try {
                    const statusRes = await fetch("/api/status");
                    if (!statusRes.ok) throw new Error("Failed to fetch status");
                    const data = await statusRes.json();

                    document.getElementById("statTotal").textContent = data.metrics.totalTracked;
                    document.getElementById("statSynced").textContent = data.metrics.synced;
                    document.getElementById("statConflicts").textContent = data.metrics.conflicts;
                    document.getElementById("statErrors").textContent = `${data.metrics.errors} errors • ${data.metrics.pending} pending`;
                    document.getElementById("statWatchDir").textContent = `Watch: ${data.config.watchDirectory}`;
                    document.getElementById("statTarget").textContent = data.config.cloudTarget;
                    document.getElementById("statEndpoint").textContent = data.config.s3EndpointOverride
                      ? `Endpoint: ${data.config.s3EndpointOverride}`
                      : `Region: ${data.config.s3Region || "us-east-1"}`;
                    document.getElementById("statStrategy").textContent = data.config.conflictStrategy;
                    document.getElementById("statDebounce").textContent = `Debounce: ${data.config.debounceMs} ms`;
                    const aiEl = document.getElementById("statAi");
                    aiEl.textContent = data.config.aiIndexingEnabled ? "ENABLED" : "DISABLED";
                    aiEl.style.color = data.config.aiIndexingEnabled ? "var(--emerald)" : "var(--text-muted)";

                    if (currentQuery.trim().length > 0) {
                      const searchRes = await fetch(`/api/search?q=${encodeURIComponent(currentQuery.trim())}`);
                      const searchData = await searchRes.json();
                      renderFiles(searchData.files);
                    } else {
                      renderFiles(data.files);
                    }

                    document.getElementById("lastUpdated").textContent = "Updated: " + new Date().toLocaleTimeString();
                  } catch (err) {
                    console.error(err);
                  }
                }

                function onSearchInput() {
                  currentQuery = document.getElementById("searchInput").value;
                  clearTimeout(searchTimer);
                  searchTimer = setTimeout(refreshData, 180);
                }

                function filterByTag(tag) {
                  document.getElementById("searchInput").value = tag;
                  currentQuery = tag;
                  refreshData();
                }

                function clearSearch() {
                  document.getElementById("searchInput").value = "";
                  currentQuery = "";
                  refreshData();
                }

                async function triggerSync() {
                  const btn = document.getElementById("syncBtn");
                  btn.disabled = true;
                  btn.textContent = "⟳ Syncing...";
                  try {
                    const res = await fetch("/api/sync", { method: "POST" });
                    const r = await res.json();
                    if (!res.ok) throw new Error(r.error || "Sync failed");
                    const msg = `Sync Complete — Uploaded: ${r.uploadedCount}, Downloaded: ${r.downloadedCount}, Skipped: ${r.skippedCount}, Conflicts: ${r.conflictsResolvedCount}, Errors: ${r.errorCount}`;
                    showToast(msg, r.successful ? "ok" : "err");
                    await refreshData();
                  } catch (e) {
                    showToast("Sync error: " + e.message, "err");
                  } finally {
                    btn.disabled = false;
                    btn.textContent = "⟳ Sync Now";
                  }
                }

                function showToast(msg, type) {
                  const toast = document.getElementById("syncToast");
                  toast.className = "toast visible " + type;
                  document.getElementById("toastMessage").textContent = msg;
                }

                function hideToast() {
                  document.getElementById("syncToast").className = "toast";
                }

                applySavedTheme();
                refreshData();
                setInterval(() => {
                  if (document.getElementById("autoRefreshToggle").checked) {
                    refreshData();
                  }
                }, 3000);
              </script>
            </body>
            </html>
            """;
}
