# Alexey Ekimenko

**Solutions & AI Architect (Java Ecosystem) | Distributed Systems, LLM Orchestration & Intelligent Data Platforms**

I design fault-tolerant JVM integration platforms and production AI workflows—connecting deterministic enterprise backends with local generative AI, resilient data ingestion, and automated data warehouse pipelines.

### 🎯 Core Architectural Focus
* **Enterprise AI & LLM Engineering:** Local LLM inference on Java (`LangChain4j`, `Ollama`), structured JSON outputs, deterministic guardrails, LLM-as-a-Judge validation, and hybrid RAG entity resolution.
* **Distributed Systems & Resilience:** Modular DDD architectures, reactive stream orchestration (`RxJava 3`), jittered exponential backoff with monotonic time-budgeting, deadlock recovery, and zero-downtime `SSLContext` hot-swapping.
* **Data Engineering & DWH:** Idempotent ETL/ELT pipelines (REST/OAuth2, Oracle, MS SQL Server, SAP BW/4HANA), transactional batching, and metadata-driven extensibility.

### 🛠 Tech Stack
* **Core & Concurrency:** Java 17+, RxJava 3, CompletableFuture, Google Guice 7, Hibernate 6 / HikariCP
* **AI & Search:** LangChain4j, Ollama (`qwen2.5:7b`, `bge-m3`), Docker Qdrant, Apache Commons Text
* **Integration & Security:** Apache HttpClient 5, OAuth2 / Preemptive Auth, JVM `cacerts` Hot-Swapping, Jackson, Apache POI
* **Quality & Ops:** JUnit 5, Mockito, P6Spy, Log4j2, machine-readable YAML scheduler contracts

### 🏗 Selected Solutions
- **Hybrid RAG & AI MDM Suite** — Local Java 17 + LangChain4j + Ollama (`qwen2.5:7b`) services resolving raw 1C ERP data into governed MDM dictionaries for MS SQL Server and SAP BW/4HANA:
   - ***[LangChain4j_NomResolution](https://github.com/an-ekimenko/LangChain4j_NomResolution):*** Hybrid RAG nomenclature resolution engine mapping ~1M catalog items via a lock-free in-memory IDF index + resumable Docker Qdrant (`bge-m3`, `dim == 1024`) vector sync (`retrieveAsync` deduplication, sparse-only fallback), `qwen2.5:7b` LLM-as-a-Judge, Russian stemming, packaging collision guards, and a 5-state dictionary.
  - ***[LangChain4j_StEntityResolution](https://github.com/an-ekimenko/LangChain4j_StEntityResolution):*** Deterministic-guarded measurement unit normalization service combining external YAML rule engines, composite numeric/container guardrails, Jaro-Winkler / bigram cosine auditing, and LLM-as-a-Judge in a 4-state governance lifecycle.
* **Reactive Multi-Module ETL Engine** ([***DataTransformationRxWorkers***](https://github.com/an-ekimenko/DataTransformationRxWorkers)) — Asynchronous RxJava 3 + Guice 7 orchestration engine syncing telemetry and financial KPIs across REST APIs, Oracle, and MS SQL Server with two-tier backpressure and shared HikariCP pooling.
- **Resilient Enterprise Ingestion Agents** — Fault-tolerant Java 17 + Guice 7 + Apache HttpClient 5 + Hibernate 6 ETL agents staging REST API telemetry into MS SQL Server for SAP BW/4HANA with dynamic TLS hot-swapping, jittered exponential backoff, and YAML scheduler receipts:
  - ***[RepairRequests](https://github.com/an-ekimenko/RepairRequests):*** Extracts and filters gas station equipment repair requests from 1C:TOiR REST APIs via preemptive IIS Basic/OAuth2 auth, SUID equipment classifier filtering, and 4-column composite-key deduplication.
  - ***[ActiveClientsNumber](https://github.com/an-ekimenko/ActiveClientsNumber):*** Synchronizes monthly and cumulative annual corporate client metrics using `Europe/Minsk` reporting window resolution, defensive numeric/overflow sanitization, and dual-layer retries surviving MS SQL Error 1205 deadlocks.
  - ***[GSPassportization](https://github.com/an-ekimenko/GSPassportization):*** Ingests gas station passport attributes (coordinates, fuel brands, service equipment statuses) via lazy-initialized pooled transport, OAuth2 token caching, and non-finite (`NaN`/`Infinity`) coordinate guards.
* **Zero-Downtime TLS Hot-Swapping** ([***CryptoCertLoader***](https://github.com/an-ekimenko/CryptoCertLoader) — Zero-dependency JDK utility intercepting upstream certificates during handshakes, updating `cacerts` with rollback safety, and hot-swapping `SSLContext` in memory without restarts.
* **Self-Healing SAP BW/4HANA Orchestration** ([***SAP-BW4HANA-ETL-Orchestration***](https://github.com/an-ekimenko/SAP-BW4HANA-ETL-Orchestration) — Metadata-driven ABAP utilities automating idempotent ADSO slice reloads, selective deletion, and hung DTP background job termination.
* **Decoupled Spreadsheet Pipelines** ([***PlannedFuelKPI***](https://github.com/an-ekimenko/PlannedFuelKPI) · [***FuelSurchargesCalculation***](https://github.com/an-ekimenko/FuelSurchargesCalculation)) — Stateful Apache POI extractors with lock-free file reads and `BigDecimal` precision controls for SAP BW ingestion.

### ✉ Contact
* **Telegram:** [@an_ekimenko](https://t.me/an_ekimenko)
* **Email:** [a.ekimenko@beloil.com](mailto:a.ekimenko@beloil.com)

