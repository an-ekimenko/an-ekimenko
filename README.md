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
* **Hybrid RAG & AI MDM Suite** ([LangChain4j_NomResolution](https://github.com/an-ekimenko/LangChain4j_NomResolution) · [LangChain4j_StEntityResolution](https://github.com/an-ekimenko/LangChain4j_StEntityResolution)) — Local Java 17 + LangChain4j + Ollama services resolving ~652k raw ERP items into governed MDM dictionaries via in-memory IDF + Qdrant vector search, YAML guardrails, and LLM-as-a-Judge.
* **Reactive Multi-Module ETL Engine** ([DataTransformationRxWorkers](https://github.com/an-ekimenko/DataTransformationRxWorkers)) — Asynchronous RxJava 3 + Guice 7 orchestration engine syncing telemetry and financial KPIs across REST APIs, Oracle, and MS SQL Server with two-tier backpressure and shared HikariCP pooling.
* **Resilient Enterprise Ingestion Agents** ([RepairRequests](https://github.com/an-ekimenko/RepairRequests) · [ActiveClientsNumber](https://github.com/an-ekimenko/ActiveClientsNumber) · [GSPassportization](https://github.com/an-ekimenko/GSPassportization)) — Fault-tolerant HttpClient 5 + Hibernate 6 agents featuring preemptive IIS auth, OAuth2 token caching, dual-layer retries (surviving MS SQL Error 1205 deadlocks), and composite-key deduplication.
* **Zero-Downtime TLS Hot-Swapping** ([CryptoCertLoader](https://github.com/an-ekimenko/CryptoCertLoader)) — Zero-dependency JDK utility intercepting upstream certificates during handshakes, updating `cacerts` with rollback safety, and hot-swapping `SSLContext` in memory without restarts.
* **Self-Healing SAP BW/4HANA Orchestration** ([ABAP-programs-for-SAP-BW-4HANA](https://github.com/an-ekimenko/ABAP-programs-for-SAP-BW-4HANA)) — Metadata-driven ABAP utilities automating idempotent ADSO slice reloads, selective deletion, and hung DTP background job termination.
* **Decoupled Spreadsheet Pipelines** ([PlannedFuelKPI](https://github.com/an-ekimenko/PlannedFuelKPI) · [FuelSurchargesCalculation](https://github.com/an-ekimenko/FuelSurchargesCalculation)) — Stateful Apache POI extractors with lock-free file reads and `BigDecimal` precision controls for SAP BW ingestion.

### ✉ Contact
* **Telegram:** [@an_ekimenko](https://t.me)
* **Email:** [zalalg2021@gmail.com](mailto:zalalg2021@gmail.com)

