package com.monisha.sync.web;

import com.monisha.sync.ai.GeminiMetadataExtractor;
import com.monisha.sync.cloud.LocalMockStorageProvider;
import com.monisha.sync.config.SyncConfig;
import com.monisha.sync.engine.ConflictResolutionStrategy;
import com.monisha.sync.engine.SyncEngine;
import com.monisha.sync.retry.DeadLetterQueue;
import com.monisha.sync.retry.RetryExecutor;
import com.monisha.sync.state.SyncStateStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WebDashboardServerTest {

    @Test
    void testDashboardEndpointsEndToEnd(@TempDir Path tempDir) throws Exception {
        Path watchDir = tempDir.resolve("watch");
        Path mockCloudDir = tempDir.resolve("mock-cloud");
        Files.createDirectories(watchDir);

        Path sampleDoc = watchDir.resolve("architecture.md");
        Files.writeString(sampleDoc, "# Cloud Sync Architecture\nLeverages Java 21 Virtual Threads and MinIO S3 storage.");

        SyncConfig config = new SyncConfig(
                watchDir.toString(),
                "test-dashboard-bucket",
                "us-east-1",
                "http://localhost:9000",
                200,
                9090,
                "KEEP_BOTH",
                true,
                List.of("*.tmp", ".jcloud/**"));

        try (var stateStore = new SyncStateStore(watchDir.resolve(".jcloud").resolve("state.db"));
             var storage = new LocalMockStorageProvider(mockCloudDir)) {

            GeminiMetadataExtractor extractor = new GeminiMetadataExtractor(HttpClient.newHttpClient(), "", "https://example.com");
            SyncEngine engine = new SyncEngine(
                    watchDir,
                    storage,
                    stateStore,
                    config.createIgnoreMatcher(),
                    ConflictResolutionStrategy.KEEP_BOTH,
                    4,
                    new RetryExecutor(),
                    new DeadLetterQueue(watchDir.resolve(".jcloud").resolve("dlq.log")),
                    extractor);

            try (var server = new WebDashboardServer(0, config, engine, stateStore, true)) {
                server.start();
                String baseUrl = "http://localhost:" + server.getPort();
                HttpClient client = HttpClient.newHttpClient();

                // 1. Trigger POST /api/sync
                HttpRequest syncReq = HttpRequest.newBuilder(URI.create(baseUrl + "/api/sync"))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build();
                HttpResponse<String> syncRes = client.send(syncReq, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, syncRes.statusCode());
                assertTrue(syncRes.body().contains("\"successful\":true"));
                assertTrue(syncRes.body().contains("\"uploadedCount\":1"));
                assertTrue(syncRes.body().contains("architecture.md"));

                // 2. Query GET /api/status
                HttpRequest statusReq = HttpRequest.newBuilder(URI.create(baseUrl + "/api/status")).GET().build();
                HttpResponse<String> statusRes = client.send(statusReq, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, statusRes.statusCode());
                assertTrue(statusRes.body().contains("\"totalTracked\":1"));
                assertTrue(statusRes.body().contains("\"synced\":1"));
                assertTrue(statusRes.body().contains("\"relativePath\":\"architecture.md\""));
                assertTrue(statusRes.body().contains("\"syncStatus\":\"SYNCED\""));
                assertTrue(statusRes.body().contains("\"aiSummary\":"));
                assertTrue(statusRes.body().contains("\"aiTags\":"));

                // 3. Query GET /api/search?q=architecture
                HttpRequest searchReq = HttpRequest.newBuilder(URI.create(baseUrl + "/api/search?q=architecture")).GET().build();
                HttpResponse<String> searchRes = client.send(searchReq, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, searchRes.statusCode());
                assertTrue(searchRes.body().contains("\"totalMatches\":1"));
                assertTrue(searchRes.body().contains("architecture.md"));

                // 4. Query GET / HTML page
                HttpRequest htmlReq = HttpRequest.newBuilder(URI.create(baseUrl + "/")).GET().build();
                HttpResponse<String> htmlRes = client.send(htmlReq, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, htmlRes.statusCode());
                assertTrue(htmlRes.body().contains("JCloudSync Dashboard"));
                assertTrue(htmlRes.body().contains("/api/sync"));
            }
        }
    }
}
