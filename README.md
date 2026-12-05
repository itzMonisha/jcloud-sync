# JCloudSync

> **Enterprise-grade, bidirectional cloud synchronization tool written in modern Java 21.**  
> Built with Java NIO, SQLite, AWS SDK v2, Picocli, Java 21 Virtual Threads, and Google Gemini AI Semantic Indexing.

[![Java Version](https://img.shields.io/badge/Java-21%2B-blue.svg)](https://openjdk.org/projects/jdk/21/)
[![Build Tool](https://img.shields.io/badge/Maven-3.9%2B-orange.svg)](https://maven.apache.org/)
[![Cloud Storage](https://img.shields.io/badge/AWS%20S3-v2.x-yellow.svg)](https://aws.amazon.com/s3/)
[![License](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph LocalSystem["Local File System"]
        LocalFiles["Monitored Directory (./sync-folder)"]
        Watcher["DirectoryWatcher (Java NIO WatchService)"]
        Debounce["Sliding Debounce Window (500ms)"]
        Ignore["IgnoreMatcher (Glob PathMatcher)"]
    end

    subgraph CoreEngine["JCloudSync Core Engine"]
        Engine["SyncEngine Orchestrator"]
        VThreads["Java 21 Virtual Threads Pool"]
        Sem["Bounded Transfer Semaphore (Max: 8)"]
        Retry["RetryExecutor (Exponential Backoff + Jitter)"]
        DLQ["DeadLetterQueue (.jcloud/dead_letter.log)"]
        Conflict["Conflict Resolver (LOCAL_WINS / REMOTE_WINS / KEEP_BOTH)"]
        Hasher["FileHasher (SHA-256 / HexFormat)"]
    end

    subgraph StateStorage["Local State Store"]
        SQLite["SyncStateStore (SQLite WAL Mode)"]
        Metadata["FileState (Hashes, Epochs, Status, AI Tags, Summary)"]
    end

    subgraph AI["Enterprise AI Layer"]
        Gemini["GeminiMetadataExtractor (Java 21 HttpClient)"]
        GeminiAPI["Google Gemini REST API"]
    end

    subgraph CloudLayer["Cloud Storage Providers (Adapter Pattern)"]
        Interface["CloudStorageProvider"]
        S3["S3StorageProvider (AWS S3)"]
        LocalStack["MinIO / LocalStack (Endpoint Override)"]
        Mock["LocalMockStorageProvider (Offline Mode)"]
    end

    LocalFiles --> Watcher
    Watcher --> Ignore
    Ignore --> Debounce
    Debounce --> Engine

    Engine --> VThreads
    VThreads --> Sem
    Sem --> Retry
    Retry --> Interface
    Retry -.->|Max Retries Exhausted| DLQ
    Engine --> Conflict
    Engine --> Hasher
    Engine --> SQLite
    SQLite --> Metadata

    Engine -.->|--ai-index| Gemini
    Gemini --> GeminiAPI
    Gemini -.->|Summary & Tags| SQLite

    Interface --> S3
    Interface --> LocalStack
    Interface --> Mock
```

---

## Bidirectional Sync & Conflict Resolution

```mermaid
sequenceDiagram
    autonumber
    actor User as Client / Watcher
    participant SE as SyncEngine
    participant SS as SyncStateStore (SQLite)
    participant CP as CloudStorageProvider (S3/Mock)
    participant AI as Gemini AI Extractor

    User->>SE: trigger sync / file change event
    SE->>SS: fetch last known state
    SE->>CP: list remote objects & metadata
    SE->>SE: compare local hash vs. remote hash vs. state hash

    alt Local modified, Remote unchanged
        SE->>CP: uploadFile(localPath, remoteKey)
        opt AI Indexing Enabled (--ai-index)
            SE->>AI: extractMetadata(localPath)
            AI-->>SE: DocumentAiMetadata(summary, tags)
        end
        SE->>SS: upsert(relPath, hash, epoch, SYNCED, summary, tags)
    else Remote modified, Local unchanged
        SE->>CP: downloadFile(remoteKey, localPath)
        SE->>SS: upsert(relPath, hash, epoch, SYNCED)
    else Bidirectional Conflict (Both Modified)
        alt Strategy = LOCAL_WINS
            SE->>CP: uploadFile(localPath, remoteKey)
            SE->>SS: upsert(relPath, localHash, SYNCED)
        else Strategy = REMOTE_WINS
            SE->>CP: downloadFile(remoteKey, localPath)
            SE->>SS: upsert(relPath, remoteHash, SYNCED)
        else Strategy = KEEP_BOTH
            SE->>SE: copy localPath -> <name>.conflict.<timestamp>.<ext>
            SE->>CP: downloadFile(remoteKey, localPath)
            SE->>SS: record conflict file + remote file
        end
    else File Deleted Remotely
        SE->>SE: delete local file
        SE->>SS: delete(relPath)
    else File Deleted Locally
        SE->>CP: deleteFile(remoteKey)
        SE->>SS: delete(relPath)
    end
```

---

## Core Features

- **Java 21 Virtual Threads**: Massive throughput using `Executors.newVirtualThreadPerTaskExecutor()` paired with a bounded `Semaphore` to prevent socket starvation and cloud throttling.
- **SQLite Metadata Engine**: Embedded SQLite database (`state.db`) configured with Write-Ahead Logging (`PRAGMA journal_mode=WAL`) for atomic upserts and sub-millisecond status lookups.
- **FDE Multi-Cloud Adapter Pattern**: Uniform `CloudStorageProvider` interface supporting AWS S3, MinIO, LocalStack, and offline `LocalMockStorageProvider`.
- **Intelligent Change Detection**: Computes cryptographic SHA-256 hashes via `MessageDigest` and `HexFormat` to differentiate actual byte alterations from metadata-only filesystem touches.
- **Sliding Debounce Window**: Java NIO `WatchService` with recursive directory registration that coalesces rapid editor saves and discards ephemeral temp files.
- **Exponential Backoff with Full Jitter**: Resilient network retries with randomized backoff delays and a dead-letter log (`.jcloud/dead_letter.log`).
- **AI Semantic Search**: Integrates Google Gemini 1.5 Flash via Java 21 `HttpClient` to extract document summaries and semantic topic tags for full-text keyword and semantic search.

---

## CLI Usage Guide

Build the executable fat JAR:
```bash
mvn clean package
```

### 1. Initialize Starter Configuration
```bash
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar init
```
Generates a starter `config.yaml` with bucket details, watch directory, and default ignore patterns.

### 2. Run a Single Reconciliation Pass
```bash
# Sync once with remote AWS S3 / MinIO
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar sync --once

# Sync once in offline mock mode
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar sync --once --mock

# Sync once with AI Semantic Indexing enabled
export GEMINI_API_KEY="your-api-key"
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar sync --once --ai-index
```

**Sample Reconciliation Output:**
```text
================================================================================
                     JCLOUDSYNC RECONCILIATION SUMMARY                          
================================================================================
  Target: s3://jcloud-sync-dev | Strategy: KEEP_BOTH | AI Indexing: ENABLED
--------------------------------------------------------------------------------
  CATEGORY               COUNT    DETAILS / FILES                              
--------------------------------------------------------------------------------
  Uploaded (Local)       3        docs/architecture.md, data/q3-report.pdf (+1 more)
  Downloaded (Remote)    1        specs/api-contract.yaml                      
  Skipped (In Sync)      12       (Files up to date)                           
  Conflicted (Resolved)  1        notes.txt (.conflict created)                
  Deleted (Local)        0        -                                            
  Deleted (Remote)       0        -                                            
  Errors / DLQ           0        -                                            
--------------------------------------------------------------------------------
  Reconciliation Status: SUCCESS (Total Processed: 17)
================================================================================
```

### 3. Continuous File System Watcher + Live Web Dashboard
```bash
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar watch --ai-index
```
Recursively watches the target directory for real-time changes and starts the embedded Web Dashboard at **`http://localhost:8085`**. Supports graceful shutdown on `Ctrl+C` (SIGINT/SIGTERM) via runtime shutdown hooks.

### 4. Standalone Embedded Web Dashboard (`ui`)
```bash
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar ui --ai-index
# Or offline mode on custom port:
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar ui --mock --port 8085
```
Starts the interactive Web Dashboard (`GET /`) and JSON REST API (`GET /api/status`, `GET /api/search?q=<query>`, `POST /api/sync`) powered by Java 21 `HttpServer` and Virtual Threads.

### 5. Inspect State & Metrics
```bash
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar status
```
Displays tracked files, synchronization status (`SYNCED`, `PENDING`, `CONFLICT`), file sizes, and hash prefixes.

### 6. Semantic Search
```bash
java -jar target/jcloud-sync-1.0.0-SNAPSHOT.jar search "virtual threads"
```

**Sample Search Output:**
```text
================================================================================
                         JCLOUDSYNC SEMANTIC SEARCH                             
================================================================================
  Query: "virtual threads" | Target: s3://jcloud-sync-dev/
--------------------------------------------------------------------------------
  [1] docs/architecture.md
      Cloud URI: s3://jcloud-sync-dev/docs/architecture.md
      Status:    SYNCED (4.2 KB)
      Tags:      [architecture, virtual-threads, concurrency, s3]
      Summary:   Technical specification outlining Java 21 Virtual Threads and semaphore-bounded cloud transfers.
--------------------------------------------------------------------------------
  Total Matches: 1
================================================================================
```

---

## Configuration (`config.yaml`)

```yaml
watchDirectory: "./sync-folder"
s3Bucket: "jcloud-sync-dev"
s3Region: "us-east-1"
s3EndpointOverride: "http://localhost:4566"   # Optional: MinIO / LocalStack URL
debounceMs: 500                              # Coalescing window in milliseconds
metricsPort: 9090
dashboardPort: 8085
conflictStrategy: "KEEP_BOTH"                # LOCAL_WINS | REMOTE_WINS | KEEP_BOTH
aiIndexingEnabled: false                     # Set true or pass --ai-index flag
ignorePatterns:
  - "*.tmp"
  - "*.swp"
  - ".git/**"
  - ".DS_Store"
  - ".jcloud/**"
```

---

## Benchmark & Design Notes

### 1. Java 21 Virtual Threads vs. OS Thread Pools
Traditional thread pool executors (`ThreadPoolExecutor`) incur ~1 MB stack memory overhead per thread and context switching penalties when managing hundreds of concurrent transfer sockets. JCloudSync uses **Java 21 Virtual Threads** (`Thread.ofVirtual()`), allowing millions of concurrent tasks to block on network and disk I/O without monopolizing OS threads.

### 2. Bounded Concurrency via Semaphores
Spawning unbounded transfers across hundreds of files can trigger TCP socket exhaustion, local file descriptor limits (`ulimit`), or S3 HTTP 503 SlowDown rate limits. JCloudSync pairs virtual threads with a **`Semaphore(maxConcurrentTransfers)`** (default 8 permits) so only $N$ active network streams transfer simultaneously, while queued tasks remain parked on virtual thread continuations with negligible CPU overhead.

### 3. Zero-Allocation Cryptographic Fingerprinting
Using `java.util.HexFormat.of().formatHex(...)` combined with a 64 KB `InputStream` buffer eliminates unnecessary intermediate string and byte allocations during SHA-256 calculation.

### 4. SQLite Write-Ahead Logging (WAL)
By enabling `PRAGMA journal_mode=WAL` and `PRAGMA synchronous=NORMAL`, reads and writes to `state.db` execute concurrently without database lock contention.

---

## Live Demo Guide (Docker Compose + Web Dashboard + MinIO)

`jcloud-sync` includes a production Docker Compose setup pairing the synchronization engine + embedded Web Dashboard with a local MinIO S3 cluster and SQLite WAL persistence.

### 1. Start the Full Stack
```bash
# Optional: set GEMINI_API_KEY for live Gemini summaries (falls back to local heuristics if unset)
# export GEMINI_API_KEY="your-gemini-api-key"

docker compose up -d --build
```
The target S3 bucket (`jcloud-sync-dev`) is auto-created automatically on startup.

### 2. Open the Live Interfaces
- **JCloudSync Web Dashboard:** [http://localhost:8085](http://localhost:8085)
  - Displays live tracked file metrics, SHA-256 fingerprints, sync status badges, AI summaries, and clickable semantic tags.
  - Features an interactive semantic search bar (`GET /api/search?q=...`), a **Sync Now** button (`POST /api/sync`), Dark/Light theme toggle, and 3-second auto-refresh.
- **MinIO S3 Console:** [http://localhost:9001](http://localhost:9001) (Username: `minioadmin`, Password: `minioadmin`)
  - Inspect the `jcloud-sync-dev` bucket directly to verify synchronized S3 objects.
- **MinIO S3 API Endpoint:** `http://localhost:9000`

### 3. Test Real-Time Sync & AI Indexing
Drop any `.md`, `.txt`, or `.pdf` document into `./sync-folder`:
```bash
echo "# Distributed Systems Demo" > ./sync-folder/faculty_demo.md
echo "End-to-end Java 21 cloud sync with MinIO S3 and SQLite WAL." >> ./sync-folder/faculty_demo.md
```
Within a few seconds:
1. Check `http://localhost:8085` — `faculty_demo.md` appears with status `SYNCED`, SHA-256 fingerprint, AI summary, and semantic tags.
2. Check `http://localhost:9001` — `faculty_demo.md` appears inside the `jcloud-sync-dev` MinIO bucket.
3. Run a semantic CLI or API query:
   ```bash
   curl "http://localhost:8085/api/search?q=distributed"
   ```

### 4. Standalone Docker Image Build
```bash
docker build -t jcloud-sync:latest .
```

---

## Automated CI/CD Pipeline

The `.github/workflows/ci.yml` workflow runs automatically on every push and pull request to `main`/`master`:
1. **Build & Test**: Compiles on Temurin JDK 21 and runs JUnit 5 + Testcontainers tests.
2. **Package**: Builds the executable fat JAR and executes smoke tests (`init`, `sync --once --mock`, `status --mock`).
3. **Artifact Archive**: Stores `target/jcloud-sync-1.0.0-SNAPSHOT.jar` for release distribution.
4. **Docker Verification**: Runs Docker Buildx to validate the multi-stage container build and executes a container smoke test.

