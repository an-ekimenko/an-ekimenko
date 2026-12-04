# Alexey Ekimenko

**Enterprise Integration Architecture, Resilient Data Pipelines & Distributed System Design.**

Solutions & Integration Architect specializing in fault-tolerant data ecosystems, legacy-to-modern system bridging (SAP BW/4HANA, 1C, RDBMS), and modularizing monolithic ETL workflows into scalable, maintainable services.

* **Architectural Governance & Design:** Domain-Driven Modularization (DDD), Separation of Concerns (SoC), Metadata-Driven Extensibility, Fault-Tolerant & Self-Healing Systems, Zero-Downtime Security Lifecycle, NFR Optimization (Throughput, Reliability, Observability).
* **Integration & Data Engineering:** End-to-End ETL/ELT Pipelines, Multi-Source Ingestion (REST/OAuth2, JDBC, Legacy File Formats), Idempotent Data Processing & Deduplication, Transactional Batching, High-Concurrency Stream Orchestration.
* **Technology Ecosystem:** Java Enterprise (JDK 17+), Reactive Streams (RxJava 3), AI & LLM Orchestration (LangChain4j, Ollama Structured Outputs, Deterministic Guardrails & LLM-as-a-Judge), NLP & Fuzzy Matching (Apache Commons Text), Dependency Injection (Google Guice), Resilience Patterns (Exponential Backoff & Jitter, Circuit/Budget Controls), Hibernate / HikariCP, Apache HttpClient 5, Automated QA (JUnit 5, Mockito), Structured Observability & Telemetry.

---
## 🏗 Selected Enterprise Architectural Solutions

### 1. [Reactive Multi-Module Data Transformation & Ingestion Engine](https://github.com/an-ekimenko/DataTransformationRxWorkers)

*Target Systems: Enterprise REST APIs | Oracle Database | MS SQL Server Staging (PSA) | SAP BW/4HANA*

- **Architectural Challenge & Solution:** Enterprise reporting in **SAP BW/4HANA** required scheduled synchronization of heterogeneous telemetry and financial accounting metrics from disparate upstream gateways without thread exhaustion or database lock contention. Architected and built a modular, asynchronous ETL orchestration engine on **RxJava 3** and **Google Guice 7** hosting two specialized domain workers:
  - **`ACN_Worker` *(Corporate Client Telemetry)*:** Extracts monthly active corporate client statistics from REST APIs for the preceding reporting period (`Europe/Minsk`) and loads deduplicated metrics into MS SQL Server.
  - **`FI_Worker` *(Financial Indicators — Form 12)*:** Concurrently pulls current balance sheet payloads from REST APIs and historical baseline KPI snapshots from **Oracle Database** (`CompletableFuture`), computing accounting indicators on the fly (Revenue, Net Profit, Return on Sales) before staging into MS SQL Server.
- **Key Architectural Highlights:**
  - **`AbstractResilientWorker` Base Class:** Encapsulates lifecycle safety, monotonic execution time budgeting (`System.nanoTime()` vs `max_timeout_ms`), overflow-safe exponential backoff with jitter (`ThreadLocalRandom` via `RANDOMIZATION_FACTOR`), and fast-fail retry pruning across all worker modules.
  - **Jitter-Tolerant Scheduling & Two-Tier Backpressure:** Evaluates schedules within a `2000 ms` execution window paired with `lastExecutionMap` slot deduplication, RxJava `isRunning()` stream gates, and `AtomicBoolean` execution locks to prevent overlapping runs and MS SQL exclusive lock (`X-lock`) contention.
  - **Shared Connection Pooling & Metadata-Driven Persistence:** Centralizes a singleton **HikariCP** connection pool in `SharedInfraModule` (`SessionFactory`), dynamically loads JPA entity models via classpath reflection from `entities.yaml`, and supports CLI crisis-mode overrides (`xn` / `xn <alias>`) defined in `application.yaml`.
  - **Testing (`JUnit 5` & `Mockito`):** Comprehensive unit test suite across all 4 Maven modules (`AbstractResilientWorkerTest`, `RxSchedulerMainTest`, `ACN_AppTest`, `FI_AppTest`, custom JSON deserializers, and atomic `ExecutionResultWriterTest`) utilizing `@TempDir` and static mocks.


### [2. Deterministic-Guarded AI Master Data Entity Resolution Engine](https://github.com/an-ekimenko/LangChain4j_StEntityResolution.git)
*Target Systems: 1C ERP Staging | MS SQL Server | Local LLM (Ollama) | SAP BW/4HANA*

- **Architectural Challenge & Solution:** Volatile 1C ERP staging layers continuously ingest fragmented, unstandardized unit of measurement strings (e.g., `"к-т"`, `"туб. 15 мл"`, `"канстра 20лтр"`), breaking downstream analytical aggregations in **SAP BW/4HANA**. Designed and built **LangChain4j_StEntityResolution** in Java 17 and Google Guice 7—a deterministic-guarded AI integration service that normalizes raw unit variants into a centrally governed **MDM_Unit_Dictionary** reference table without relying on cloud APIs.
- **Key Architectural Highlights:**
  - **4-State Governance Lifecycle & Checkpointed Persistence:** Deduplicates incoming unit strings against `MDM_Unit_Dictionary` prior to LLM inference and manages every proposed mapping across four lifecycle states (`AUTO_VERIFIED`, `APPROVED`, `NEEDS_REVIEW` quarantine, and `REJECTED`) with audit trails (`ValidationReason`). Persists resolved batches in transactional checkpoints of 50 records via `HibernateBatchExecutor` (backed by exponential backoff with jitter) so partial progress is never lost on runtime failures.
  - **Structured Outputs & Externalized YAML Guardrails:** Enforces LangChain4j JSON Schema outputs (`qwen2.5:7b`, `temperature = 0.0`) audited by `NumericGuardrail`. Externalizes unit and packaging dictionaries into `config/unit-rules.yml` and `config/container-rules.yml` for zero-recompilation updates, enforces canonical names on both standalone tokens and compound expressions, and automatically repairs container typos (e.g., `"канстра"` &rarr; `"канистра"`) using bounded Levenshtein distance and Jaro-Winkler similarity (`>= 0.90`).
  - **Multi-Stage Verification & Automated Rule Discovery:** Protects data integrity in `MappingValidationService` by blocking dropped numbers (e.g., preventing `"штука 180 грамм"` &rarr; `"шт"`), preserving scale multipliers (`тыс`, `млн`, `млрд`), and preventing unverified collapses of full words into single-letter units (`"лист"` &rarr; `"л"`). Suspicious pairs undergo secondary semantic auditing via an **LLM-as-a-Judge** agent (`UnitVerifierAgent`), while `UnknownRulesCollector` logs unrecognized tokens and exports frequency-sorted YAML candidate templates (`*-candidates.yml`) for human-in-the-loop dictionary expansion.
 
### 3. Decoupled KPI & Surcharge Analytical Ingestion Pipeline

*Target Systems: SAP BW Data Bus | Corporate Data Warehouses*

* **Architectural Challenge & Solution:** Replaced a set of tightly coupled legacy monolith classes with a modular ingestion architecture designed around strict **Separation of Concerns (SoC)** and **Single Responsibility Principles (SRP)**. This architectural blueprint is deployed across **two distinct yet structurally aligned extraction utilities** targeting corporate spreadsheets:
  * **[FuelSurchargesCalculation](https://github.com/an-ekimenko/FuelSurchargesCalculation.git)** — Specifically engineered to parse critical retail fuel surcharge structures.
  * **[PlannedFuelKPI](https://github.com/an-ekimenko/PlannedFuelKPI.git)** — Designed to extract complex, volatile multi-layered organizational Key Performance Indicators.
  
  By isolating initialization, file streaming, cell-parsing, and serialization into independent components, both systems completely shield downstream analytical platforms from evolving worksheet structures.

* **Solutions & Decoupling Highlights:**
  * **Stateful Tracking Pattern:** Implemented dynamic state-aware processing to resolve vertical merged cell vectors (where native evaluations drop cell value properties outside the top-left coordinate origin), maintaining the context of parent metrics during row-by-row traversal without heavy in-memory multi-pass caching.
  * **Loose Coupling via Abstraction:** Utilized Factory-like dynamic binary signature analysis to completely decouple low-level components from concrete spreadsheet classes. The initialization layer remains unchanged even if future library updates introduce new file extensions, while successfully neutralizing manual human error (improperly renamed files).
  * **Zero-Loss Precision Control:** Enforced arithmetic ledger stability with programmatic ceiling rules via exact `BigDecimal` mapping, preventing scientific exponential notations and multi-million rounding drift within the automated SAP integration bus.

### 4. Resilient REST-to-PSA Enterprise Ingestion Agents Suite
*Target Systems: Enterprise REST APIs | Microsoft IIS 10.0 / 1C:TOiR | MS SQL Server Staging (PSA) | SAP BW/4HANA*

- **Shared Architectural Foundation & Capabilities:**
  - **Modular DI & Declarative Configuration:** Built on **Google Guice 7** with strict Separation of Concerns (`SoC`), shared classpath topology, and a `Fail-Fast properties.yaml` configuration defining authentication strategies, connection/read timeouts (`connect_timeout_ms`, `response_timeout_ms`), initial backoff delays (`initial_timeout_ms`), and overall API execution time budgets (`max_timeout_ms`).
  - **Pooled Transport & Auth:** Powered by **Apache HttpClient 5** supporting `basic`, static `token`, `oauth2` (with in-memory token caching), and `none` schemes.
  - **Zero-Downtime TLS & Resiliency:** Features `lazy client initialization`, `runtime JVM cacerts hot-swapping`, and `jittered exponential backoff retries`.
  - **Defensive Processing & Observability:** Includes `fault-tolerant` Jackson `deserializers`, composite-key deduplication, `transactional` Hibernate 6+ `batch persistence`, `JUnit 5 / Mockito tests`, and `machine-readable scheduler receipts` (*`exchange/result.yaml`*).

- **Specialized Ingestion Agents & Distinctive Features:**
  - [**GSPassportization** *(Gas Station Passport & Infrastructure Staging)*](https://github.com/an-ekimenko/GSPassportization): Extracts master reference data and technical passports of gas station complexes (addresses, geo-coordinates, available fuel grades, and active service equipment statuses) from upstream web APIs into MS SQL Server for **SAP BW/4HANA** analytics. Defensively normalizes polymorphic coordinates (filtering `NaN`/`Infinity`), sanitizes and flattens fuel arrays into comma-separated strings (with scalar fallback), and enforces positive integer station identifiers with overflow protection.
  - [**RepairRequests** *(1C:TOiR Equipment Maintenance & Repair Staging)*](https://github.com/an-ekimenko/RepairRequests): Synchronizes unfulfilled equipment maintenance and repair requests for gas station assets (coffee machines, tire inflation stations, vacuum cleaners) from the **1C:TOiR** REST API into MS SQL Server for **SAP BW/4HANA** operational reporting. Bypasses stateless Microsoft IIS 10.0 (`wsisapi.dll`) proxy drops via preemptive `BasicAuthCache` credentials, dynamically computes annual reporting windows (`Europe/Minsk`), and filters payloads by configurable equipment classifier suffixes.
  - [**ActiveClientsNumber** *(Corporate Client Activity & Monthly Metrics Agent)*](https://github.com/an-ekimenko/ActiveClientsNumber): Collects monthly and cumulative year-to-date statistics of active corporate clients segmented by corporate member codes (`memberCode`) into MS SQL Server to feed **SAP BW/4HANA** B2B analytics. Dynamically resolves preceding calendar month boundaries anchored to `Europe/Minsk`, executes two-step OAuth2 authentication with in-memory token caching, deduplicates records by composite keys (`YYYYMM` + `memberCode`), and extends jittered exponential backoff retries to the Hibernate DAO layer to survive MS SQL deadlocks (`Error 1205`).

### [5. Dynamic Cryptographic SSL/TLS Trust Store Hot-Swapping System](https://github.com/an-ekimenko/CryptoCertLoader)
*Target Systems: JVM Security Infrastructure | Distributed Integration Apps*
* **Architectural Challenge & Solution:** Designed a zero-dependency, pluggable shared-library component automating SSL certificate verification and trust boundaries across neighboring operational modules. It enables enterprise client applications to survive upstream corporate certificate rotations with zero service downtime.
* **Solutions & Decoupling Highlights:**
  * **In-Memory SSLContext Hot-Swapping:** Programmatically intercepts remote certificate chains atomically during secure TLS handshakes using low-overhead discarding body handlers. It updates the physical trust store (cacerts) and dynamically injects the modified SSLContext into active JVM memory on-the-fly, allowing active network clients to leverage fresh certificates instantly without requiring application restarts.
  * **Validity & Unique Metadata Mapping:** Generates deterministic unique aliases based on X500Principal signatures and automatically replaces local certificates failing validation checks, keeping the trust store clean.
  * **Proactive Backup & Rollback Pipeline:** Implements transactional atomicity for filesystem writes. Generates automated, timestamped backups of the master cacerts file before committing updates, triggering immediate rollback sequences upon detecting I/O faults to protect JVM security integrity.

---

## 📦 Global Artifact Deployment Topology

To maximize operational resource efficiency and maintain a low memory and disk footprint across production hosts, all solutions adopt a strict **Decoupled Shared-Dependency Model**. Heavy third-party framework binaries are entirely stripped from individual runtime modules and dynamically linked via manifest configuration hooks:

```text
shared-environment-root/
├── dependencies/                   # Centralized shareable third-party library pool (POI, Guice, Log4j2, LangChain4j, etc.)
├── CryptoCertLoader/               # Dynamic TLS certificate validation and SSLContext hot-swapping library
├── DataTransformationRxWorkers/    # Reactive multi-worker telemetry stream transformation engine
├── LangChain4j_StEntityResolution/ # Deterministic-guarded AI MDM entity resolution service (1C -> SAP BW/4HANA)
├── GSPassportization/              # High-performance web-API staging engine for gas station assets
├── ActiveClientsNumber/            # Timezone-aware corporate member telemetry ETL agent with dual-layer retries
├── RepairRequests/                 # Preemptive authentication 1C:TOiR staging area data ingestor
├── FuelSurchargesCalculation/      # Semicolon-delimited flat CSV retail surcharge aggregator
├── AdditionalBonus/                # Large file optimization pipeline using formula-driven throttling
└── PlannedFuelKPI/                 # Dynamic Excel context parser utilizing stateful tracking patterns
```

### Operational Component Matrix

* **`dependencies/`**  
  Centralized shareable library pool (Apache POI, Log4j2, Google Guice, Hibernate, etc.) designed to enforce strict infrastructure decoupling, optimizing memory and disk footprint across the ecosystem.
* **CryptoCertLoader/**  
  Programmatic TLS Handshake Interceptor Shared Library. Automates dynamic keystore context management and hot-swaps in-memory SSLContext signatures without service restarts.
* **DataTransformationRxWorkers/** Reactive Multi-Module ETL & Ingestion Engine на базе **RxJava 3** и **Google Guice 7**. Включает универсальный паттерн отказоустойчивости `AbstractResilientWorker` (контроль таймаутов через `System.nanoTime()` и экспоненциальную задержку с джиттером через `ThreadLocalRandom`), защищённые от джиттера окна планирования (`2000 ms`), двухуровневый бпрессур-контроль (`AtomicBoolean`), общий пул соединений **HikariCP** (`SharedInfraModule` + `entities.yaml`), динамическое YAML-обнаружение воркеров (`xn` / `xn <alias>`) и покрытие тестами **JUnit 5 / Mockito**.
* **LangChain4j_StEntityResolution/** Deterministic-Guarded AI MDM Entity Resolution Service built on **Java 17**, **LangChain4j**, **Ollama (`qwen2.5:7b`)**, **Google Guice 7**, and **Hibernate 6**. Normalizes unstandardized 1C units of measurement via incremental dictionary caching with moderation states (`MDM_Unit_Dictionary`), strict JSON Schema structured outputs, composite regex guardrails (`NumericGuardrail`), multi-stage verification combining **Jaro-Winkler** lexical similarity with an **LLM-as-a-Judge** auditor (`UnitVerifierAgent`) and `NEEDS_REVIEW` quarantine routing, idempotent delta-upserts into MS SQL Server, and automated `exchange/result.yaml` execution receipts.
* **GSPassportization/** High-Performance Gas Station Asset Staging Engine utilizing Google Guice DI, multi-schema authentication (`basic`, `token`, `none`, `oauth2 with caching`), configurable transport timeouts, runtime TLS certificate rotation, defensive JSON parsing, stream deduplication, and automated `exchange/result.yaml` reporting for SAP BW/4HANA.
* **ActiveClientsNumber/** Timezone-Aware Corporate Member Telemetry ETL Agent utilizing Google Guice 7 DI, multi-schema authentication (`basic`, `token`, `none`, `oauth2` with caching), `Europe/Minsk` reporting period resolution, runtime TLS certificate rotation, dual-layer jittered exponential backoff retries (across both API fetch and MS SQL batch persistence), composite-key deduplication (`ACN_PK`), and automated `exchange/result.yaml` reporting for SAP BW/4HANA.
* **RepairRequests/**  
  Resilient Preemptive Auth 1C:TOiR Data Ingestor. A standalone synchronization module enforcing complete Separation of Concerns (SoC). It handles complex proxy-level constraints via decoupled request-scoped header injections and isolates deprecated security profiles, ensuring maximum ingestion fault-tolerance.
* **FuelSurchargesCalculation/**  
  Zero-Loss Accounting Metric Aggregator. A highly decoupled enterprise ETL engine designed around strict single-responsibility principles. It features an anti-deadlock synchronized bootstrap layer, native NIO character layer protection, and a fault-tolerant exponential backoff loop to completely bypass file-handling bottlenecks and operating system locks during downstream SAP BW loads.
* **AdditionalBonus/**  
  Cloud Excel Transformation Utility. An isolated pipeline that guarantees resource leak prevention and auto-cleanup by leveraging formula-driven connection throttling for large file optimization, delivering a fully decoupled footprint observability layer via runtime metadata state serialization.
* **PlannedFuelKPI/**  
  Resilient ETL Integration Agent. Designed around the Separation of Concerns (SoC) paradigm, this utility completely decouples stateful processing vectors to resolve complex infrastructure constraints. It features lock-free concurrent shared-stream reading via InputStream to bypass active operating system file handling locks and handles user-induced format mutations via an automated signature analysis engine.


---

### Core Architectural Principles & System Contracts

The integration platform is built on standardized architectural contracts that enforce strict decoupling, operational resilience, and predictable scaling across heterogeneous enterprise environments:

* **Plugin-Based & Metadata-Driven Extensibility:** Decouples core orchestration engines from domain business logic using Dependency Injection (DI) and declarative YAML manifests. New data sources, workers, and persistence entities can be onboarded without modifying core infrastructure code.
* **End-to-End Fault Tolerance & Self-Healing:** Implements multi-layered resilience boundaries across network and persistence tiers. Combines monotonic time-budgeted retries, jittered exponential backoff, deadlock recovery, and atomic state rollbacks to ensure continuous operation under unstable network or database conditions.
* **Automated Zero-Downtime Security Lifecycle:** Abstracts authentication (OAuth2 token caching, Preemptive Basic, Bearer) and cryptographic trust management into reusable infrastructure layers. Automated TLS certificate interception and in-memory `SSLContext` hot-swapping eliminate service downtime during upstream certificate rotations.
* **Defensive Data Contracts & Idempotency:** Enforces strict schema validation, type-overflow protection, exact decimal arithmetic (`BigDecimal`), and composite-key deduplication at the ingestion boundary—guaranteeing data integrity and safe re-runs before payloads reach analytical warehouses (SAP BW/4HANA).
* **Shared Runtime Footprint & Environment Agnosticism:** Standardizes dependency management via shared runtime libraries and dynamic execution-context resolution, minimizing memory/disk overhead on host servers while maintaining seamless portability across development, staging, and scheduled production environments.
* **Unified Observability & Automated Verification:** Standardizes execution telemetry and machine-readable status contracts (`YAML` receipts, exit codes, SQL/wire tracing) for external enterprise schedulers (Control-M, Airflow, SAP PI/PO), backed by isolated unit and behavioral test suites.
* **Deterministic AI Guardrails & Hybrid Enrichment:** Integrates local LLM inference (`LangChain4j` + `Ollama`) strictly via declarative JSON Schema contracts, incremental dictionary caching, and post-LLM regex guardrails (`NumericGuardrail`), ensuring non-destructive, deterministic entity resolution without mutating volatile ERP staging tables.

---
## 🧪 Enterprise Testing & Verification Frameworks

Architectural designs are verified against rigorous automated quality control criteria utilizing isolated, fast-executing **JUnit 5** and **Mockito** test matrices:

* **Infrastructure Virtualization:** Completely eliminates file system dependencies, IO locks, and network latency friction by simulating OS-level behaviors using temporary disk sandboxes (`@TempDir`) and mocking heavy native vendor ecosystems.
* **Private Method Isolation:** Leverages Java Reflection API wrappers to run deep functional validations directly on private processing subroutines without polluting clean class interfaces.
* **Behavioral Verification:** Employs argument captors and static method interception (`Mockito.mockStatic`) to validate the construction of authorization headers and track in-memory business-key deduplication metrics before database writes occur.

---

## ✉️ Contact & Collaboration

*   **Email:** [a.ekimenko@beloil.by]
*   **LinkedIn / Telegram:** [@an_ekimenko]
