# Alexey Ekimenko

**Solutions & AI Architect (Java Ecosystem) | Distributed Systems, LLM Orchestration & Intelligent Data Platforms**

Architecting resilient, production-grade AI systems and high-throughput data ecosystems on the JVM. I specialize in bridging deterministic enterprise architectures with generative AI—designing fault-tolerant pipelines, autonomous agentic workflows, and governed data platforms built for reliability, observability, and scale.

### 🎯 Core Architectural Focus

* **Enterprise AI & LLM Engineering:** Orchestrating production AI workflows on Java (`LangChain4j`, local & cloud inference via `Ollama`), deterministic output guardrails, `LLM-as-a-Judge` verification pipelines, semantic entity resolution, and AI-ready data preparation.
* **Distributed Systems & Resilience:** Domain-Driven Modularization (`DDD`), reactive & asynchronous stream processing (`RxJava 3`), self-healing architectures (jittered exponential backoff, monotonic time-budgeting, deadlock recovery), and zero-downtime cryptographic security (`SSLContext` hot-swapping).
* **Intelligent Data Engineering:** End-to-end idempotent ETL/ELT ingestion, multi-source integration (REST/OAuth2, RDBMS, enterprise ERP/DWH), transactional batching, and metadata-driven extensibility.

### 🛠 Technology Ecosystem

* **Core & Concurrency:** Java 17+, Reactive Streams (`RxJava 3`), `CompletableFuture`, Google Guice 7, Hibernate 6 / HikariCP
* **AI & NLP:** `LangChain4j`, `Ollama` (Structured Outputs / JSON Schema), Deterministic Guardrails, Apache Commons Text (Fuzzy/Cosine/Levenshtein)
* **Integration & Security:** Apache HttpClient 5, OAuth2 / Preemptive Auth, Dynamic JVM `cacerts` & `SSLContext` Management, Jackson, Apache POI
* **Quality & Observability:** JUnit 5, Mockito, Structured Telemetry & Machine-Readable Scheduler Contracts (`YAML` receipts, exit codes)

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

 ### 2. Enterprise AI Master Data Entity Resolution Suite (`LangChain4j` & Local LLM)

*Target Systems: 1C ERP Staging | MS SQL Server | Docker Qdrant | Local LLM (Ollama) | SAP BW/4HANA*

A family of deterministic-guarded Java 17 & Google Guice 7 AI integration services that resolve unstandardized 1C ERP master data into centrally governed MDM reference dictionaries without relying on cloud APIs.

* **Shared Architectural Foundation:**
  * **Zero-Cloud Local Inference:** Powered by LangChain4j and local Ollama (`qwen2.5:7b`) enforcing strict JSON outputs (`temperature = 0.0`), prompt sanitization, and secondary **LLM-as-a-Judge** verification.
  * **Governed Moderation & Checkpointed Persistence:** Deduplicates raw records prior to inference, isolates uncertain matches into manual review queues (`NEEDS_REVIEW`), and persists transactional batches via `HibernateBatchExecutor` with monotonic-clock exponential backoff and jitter.
  * **Self-Improving Rule & Stop-Word Discovery:** Automatically logs unrecognized tokens and frequent catalog noise into ready-to-copy YAML candidate templates (`logs/*-candidates.*`) for continuous domain tuning.
  * **Behavioral Verification (`JUnit 5` & `Mockito`):** Isolated unit and pipeline test suites covering domain guardrails, lexical/semantic fallbacks, and LLM judge routing.

* **2.1. [Measurement Unit & Packaging Resolution Engine](https://github.com/an-ekimenko/LangChain4j_StEntityResolution)** *(1C ERP → MS SQL → SAP BW/4HANA)*
  * **Focus:** High-precision normalization of fragmented unit and container strings (`"к-т"`, `"туб. 15 мл"`, `"канстра 20лтр"`, `"бочЧк. 200л"`) into a 4-state `MDM_Unit_Dictionary` for downstream **SAP BW/4HANA** reporting.
  * **Unique Mechanics:** Externalized YAML rule engines (`unit-rules.yml`, `container-rules.yml`), structural composite signatures (`"1 шт"` → `"шт"`, preserving `"+ смазка"`), bigram cosine + Levenshtein typo repair (`"канстра"` → `"канистра"`), strict Cyrillic enforcement (`"паrа"`), scale multiplier isolation (`тыс`, `млн`, `млрд`), and single-letter unit protection (blocking `"лист"` → `"л"`).

* **2.2. [Hybrid RAG Nomenclature Entity Resolution Engine](https://github.com/an-ekimenko/LangChain4j_NomResolution)** *(1C ERP → MS SQL ~652k Catalogs & Docker Qdrant → SAP BW/4HANA)*
  * **Focus:** Large-scale entity resolution of raw product and fuel names (with ~50% missing `CGI` codes and multi-day MDM registration lag) against ~652,000 canonical goods (`MDMNomenclature`) and fuel (`NomenclatureOil`) items into a 5-state `MDM_Nomenclature_Dictionary`.
  * **Unique Mechanics:** Hybrid retrieval fusing a lock-free in-memory inverted IDF index (`IndexSnapshot` via `volatile`) with dense cosine vector search in **Docker Qdrant** (`bge-m3` embeddings, deterministic UUID upserts), multi-factor reranking (**45%** IDF Dice, **30%** Jaro-Winkler, **25%** numeric consistency + `CGI` boost), Russian inflectional stemming (`"ступицы"` → `"ступиц"`), packaging/label collision guardrails (`"Контрэтикетка Керосин 200 л"` ≠ `"Керосин КО-200л."`), and automated deferred re-evaluation of `REJECTED` items.

### 3. Decoupled Spreadsheet & Analytical Ingestion Pipeline Suite

*Target Systems: Corporate Excel Workbooks (UNC Network Shares & Cloud Storage) | SAP BW Data Bus | Enterprise Data Warehouses*

- **Architectural Challenge & Solution:** Replaced tightly coupled legacy monolith scripts with a modular ingestion architecture built around strict **Separation of Concerns (SoC)** and **Single Responsibility Principles (SRP)**. This architectural blueprint powers **three specialized extraction utilities** that transform volatile corporate Excel spreadsheets (from both UNC shares and cloud repositories) into flat delimited feeds for automated **SAP BW** and enterprise DWH ingestion:
  - **[FuelSurchargesCalculation](https://github.com/an-ekimenko/FuelSurchargesCalculation)** *(Retail Fuel Surcharge & Margin Aggregator)*: Extracts retail fuel pricing parameters, operational types, and percentage trade margins from master corporate workbooks (`.xls`/`.xlsx`), normalizing decimal scaling and percentage multipliers into semicolon-delimited UTF-8 feeds for SAP BW retail analytics.
  - **[PlannedFuelKPI](https://github.com/an-ekimenko/PlannedFuelKPI)** *(Corporate KPI & Monthly Production Target Extractor)*: Parses multi-layered corporate planning spreadsheets with dynamically changing row structures and vertically merged cells, extracting parent Key Performance Indicators (`KPI`) alongside 12-month subsidiary production targets (`PON`) for SAP BW planning cubes.
  - **[AdditionalBonus](https://github.com/an-ekimenko/AdditionalBonus)** *(Cloud Bonus Workbook Extractor & SMB Publisher)*: Built on **Google Guice** and **Spire.XLS**, securely downloads high-volume (`10 MB+`) bonus calculation workbooks from cloud storage with dynamic TLS validation (`CryptoCertLoader`), extracts target worksheets and exports `#`-delimited flat files to SMB/UNC shares.
- **Solutions & Decoupling Highlights:**
  - **Stateful Tracking & Dynamic Format Detection (`Apache POI`):** Resolves vertically merged cell blocks (where secondary rows evaluate as `BLANK`) via single-pass parent context tracking, and uses `WorkbookFactory` binary signature analysis (magic numbers) to process workbooks even when operators manually misname file extensions (`.xls` vs. `.xlsx`).
  - **Lock-Free Reading & Exponential Backoff Publication:** Bypasses Windows OS file locks (`FileInputStream` shared reads) when UNC workbooks are actively open by accounting staff, and wraps network/share I/O in an **Exponential Backoff Retry Policy** to survive concurrent file collisions with downstream SAP BW extractors.
  - **Cloud Transfer Resilience & Memory Hygiene (`Spire.XLS`):** Pairs formula-driven connection handshake timeouts with unbounded read timeouts for large cloud payloads, enforces explicit native memory disposal (`workbook.dispose()`) and temp-file cleanup, and emits granular exit codes (`0`–`4`) plus YAML receipts (`exchange/result.yaml`) for scheduler diagnostics.
  - **Zero-Loss Precision Control:** Eliminates floating-point drift and scientific notation (`1.2E+2`) by normalizing regional decimal separators (`,` &rarr; `.`) and enforcing strict `BigDecimal` scaling (`RoundingMode.CEILING` / `HALF_UP`) before writing to the SAP integration bus.

### 4. Resilient REST-to-PSA Enterprise Ingestion Agents Suite
*Target Systems: Enterprise REST APIs | Microsoft IIS 10.0 / 1C:TOiR | MS SQL Server Staging (PSA) | SAP BW/4HANA*

- **Shared Architectural Foundation & Capabilities:**
  - **Modular DI & Declarative Configuration:** Built on **Google Guice 7** with strict Separation of Concerns (`SoC`), shared classpath topology, and a `Fail-Fast properties.yaml` configuration defining authentication strategies, connection/read timeouts (`connect_timeout_ms`, `response_timeout_ms`), initial backoff delays (`initial_timeout_ms`), and overall API execution time budgets (`max_timeout_ms`).
  - **Pooled Transport & Auth:** Powered by **Apache HttpClient 5** supporting `basic`, static `token`, `oauth2` (with in-memory token caching), and `none` schemes.
  - **Zero-Downtime TLS & Resiliency:** Features `lazy client initialization`, `runtime JVM cacerts hot-swapping`, and `jittered exponential backoff retries`.
  - **Defensive Processing & Observability:** Includes `fault-tolerant` Jackson `deserializers`, composite-key deduplication, `transactional` Hibernate 6+ `batch persistence`, `JUnit 5 / Mockito tests`, and `machine-readable scheduler receipts` (*`exchange/result.yaml`*).

- **Specialized Ingestion Agents & Distinctive Features:**
  - [**GSPassportization** *(Enterprise Gas Station Master Data & Telemetry Ingestion Engine)*](https://github.com/an-ekimenko/GSPassportization): High-throughput Java 17 ETL staging engine built on **Google Guice 7**, **Apache HttpClient 5**, and **Hibernate 6** that synchronizes gas station infrastructure passports and active equipment telemetry into **MS SQL Server** for **SAP BW/4HANA**. Implements state-aware lazy HTTP client initialization coupled with runtime **JVM `cacerts` / `SSLContext` hot-swapping**, custom jittered exponential backoff retries (`Retry-After` & `max_timeout_ms` budgeting), multi-schema authentication (OAuth2 token caching, Basic, Bearer), defensive JSON deserialization (filtering `NaN`/`Infinity`, overflow-safe key parsing, stream-based deduplication), and memory-bounded Hibernate transactional batching (`merge`/`flush`/`clear`).
  - [**RepairRequests** *(Enterprise 1C:TOiR Integration & Resilient Staging Engine)*](https://github.com/an-ekimenko/RepairRequests): Fault-tolerant Java 17 ETL pipeline built on **Google Guice 7**, **Apache HttpClient 5**, and **Hibernate 6+** that synchronizes enterprise equipment maintenance and repair workflows from **1C:TOiR** REST APIs into **MS SQL Server** for **SAP BW/4HANA** operational analytics. Solves stateless Microsoft IIS 10.0 (`wsisapi.dll`) proxy session drops via **Preemptive Authentication** (`BasicAuthCache`) and RFC 3986-compliant URI decoupling (`HttpHost`), enforces runtime **JVM `cacerts` TLS synchronization**, applies configurable jittered exponential backoff retries with execution time budgeting (`max_timeout_ms`), and performs early metadata-driven stream filtering, composite-key deduplication (`@Embeddable`), and memory-bounded Hibernate batch persistence.
  - [**ActiveClientsNumber** *(Enterprise Telemetry & Dual-Layer Resilient Ingestion Agent)*](https://github.com/an-ekimenko/ActiveClientsNumber): High-reliability Java 17 ETL service built on **Google Guice 7**, **Apache HttpClient 5**, and **Hibernate 6+** that synchronizes monthly and YTD corporate activity metrics into **MS SQL Server** for **SAP BW/4HANA** analytics. Features timezone-aware reporting window resolution (`Europe/Minsk`), OAuth2 Client Credentials flow with thread-safe token caching and runtime **`SSLContext` hot-swapping** (covering both API gateways and identity providers), defensive JSON normalization with `@Embeddable` composite-key deduplication (`YYYYMM` + `memberCode`), and dual-layer jittered exponential backoff retries spanning both HTTP transport and the Hibernate DAO layer (recovering from MS SQL deadlocks `Error 1205` while failing fast on constraint violations).

### [5. Dynamic Cryptographic SSL/TLS Trust Store Hot-Swapping System](https://github.com/an-ekimenko/CryptoCertLoader)
*Target Systems: JVM Security Infrastructure (`cacerts`) | Corporate API Gateways | Distributed Integration Agents*

- **Architectural Challenge & Solution:** Frequent upstream SSL/TLS certificate rotations on corporate API gateways caused `PKIX path building failed` outages across scheduled ETL agents. Engineered **CryptoCertLoader** as a zero-dependency Java shared library (built purely on standard JDK `java.net.http.HttpClient` and `javax.net.ssl`) that programmatically intercepts remote certificate chains, updates the JVM `cacerts` truststore, and hot-swaps the active `SSLContext` at runtime without process restarts.
- **Solutions & Decoupling Highlights:**
  - **Authenticated Handshake Interception (`CertUpdater` Facade):** Exposes a clean Facade API that injects credentials directly into the initial handshake request—preventing strict enterprise gateways from dropping connections (`401`/`403`) before certificate inspection completes—while discarding response payloads immediately via `HttpResponse.BodyHandlers.discarding()` to prevent memory bloat.
  - **In-Memory `SSLContext` Hot-Swapping (`KeyStoreManager`):** Re-initializes and injects the updated `SSLContext` directly into active JVM memory on the fly so HTTP connection pools  immediately leverage renewed certificates without restarting services.
  - **Deterministic Aliasing & Transactional Rollback:** Generates unique certificate aliases from `X500Principal` signatures, automatically replaces expired local entries (`checkValidity`), and creates timestamped backups (`yyyyMMdd_HHmmss`) of `cacerts` prior to disk writes—triggering an immediate rollback on any I/O failure to protect JVM security integrity.

### [6. Self-Healing SAP BW/4HANA ETL Orchestration & DWH Maintenance Suite](https://github.com/an-ekimenko/SAP-BW4HANA-ETL-Orchestration)

*Target Systems: SAP BW/4HANA & BW on HANA (7.4 / 7.5) | 1C ERP Integration | SAP Process Chains (RSPC)*

- **Architectural Challenge & Solution:** Standard SAP BW delta mechanisms and Process Chains lack built-in self-healing capabilities for upstream retroactive ERP mutations, hung DTP background workers, and dynamic slice refreshes. Extending the platform's end-to-end resilience principles directly into the data warehouse layer, architected a metadata-driven suite of native SAP BW orchestration utilities (**ABAP**) to automate ADSO maintenance, enforce idempotent loads, and eliminate manual operational intervention in daily ETL pipelines.
- **Specialized Orchestration Utilities:**
    - **Monthly ADSO Slice Refresh (`Z_BW_RELOAD_BDGDSWHSL_LM`):** Neutralizes "phantom duplicates" caused by retroactive waybill edits in 1C ERP (which generate new technical keys `UIDDocument` + `Line` and mutate historical amounts). Driven by a custom control table (`ZBW_ADSO_RELOAD`), the utility dynamically resolves prior-month calendar windows, executes selective deletion (`RSDRD_SEL_DELETION`), dispatches asynchronous DTP loads (`CL_RSBK_DTP`), enforces a 900-second lock-and-timeout guard (aborting hung `BIDTPR_*` workers via `BP_JOB_ABORT` and purging failed requests), activates verified requests (`CL_RSDSO_ACTIVATE_API`), and checkpoints completed `YYYYMM` periods to guarantee idempotency.
    
---

## 📦 Global Artifact Deployment Topology

To maximize operational resource efficiency and maintain a low memory and disk footprint across production hosts, all solutions adopt a strict **Decoupled Shared-Dependency Model**. Heavy third-party framework binaries are entirely stripped from individual runtime modules and dynamically linked via manifest configuration hooks:

```text
shared-environment-root/
├── dependencies/                   # Centralized shareable third-party library pool (POI, Guice, Log4j2, LangChain4j, etc.)
├── CryptoCertLoader/               # Dynamic TLS certificate validation and SSLContext hot-swapping library
├── DataTransformationRxWorkers/    # Reactive multi-worker telemetry stream transformation engine
├── LangChain4j_StEntityResolution/ # Deterministic-guarded AI MDM entity resolution service (1C -> SAP BW/4HANA)
├── LangChain4j_NomResolution/      # Hybrid RAG & LLM-as-a-Judge nomenclature resolution service (~652k catalogs)
├── GSPassportization/              # High-performance web-API staging engine for gas station assets
├── ActiveClientsNumber/            # Timezone-aware corporate member telemetry ETL agent with dual-layer retries
├── RepairRequests/                 # Preemptive authentication 1C:TOiR staging area data ingestor
├── FuelSurchargesCalculation/      # Semicolon-delimited flat CSV retail surcharge aggregator
├── AdditionalBonus/                # Large file optimization pipeline using formula-driven throttling
└── PlannedFuelKPI/                 # Dynamic Excel context parser utilizing stateful tracking patterns
```

---

### Core Architectural Principles & System Contracts

The integration platform is built on standardized architectural contracts that enforce strict decoupling, operational resilience, and predictable scaling across heterogeneous enterprise environments:
* **Plugin-Based & Metadata-Driven Extensibility:** Decouples core orchestration engines from domain logic via Dependency Injection (DI), declarative YAML manifests, and DWH control tables—enabling teams to onboard new data sources, workers, ETL reload flows, and persistence models without modifying core platform code.
* **End-to-End Fault Tolerance & Self-Healing:** Establishes multi-tier resilience across network, persistence, and data warehouse orchestration layers by combining monotonic time-budgeted retries, jittered exponential backoff, deadlock recovery, hung background-job termination, and atomic state rollbacks to sustain pipeline reliability during transient failures.
* **Automated Zero-Downtime Security Lifecycle:** Abstracts authentication (OAuth2 token caching, Preemptive Basic, Bearer) and cryptographic trust management into reusable infrastructure layers. Automated TLS certificate interception and in-memory `SSLContext` hot-swapping eliminate service downtime during upstream certificate rotations.
* **Defensive Data Contracts & Idempotency:** Enforces strict schema validation, type-overflow protection, exact decimal arithmetic (`BigDecimal`), and composite-key deduplication at the ingestion boundary—guaranteeing data integrity and safe re-runs before payloads reach analytical warehouses (SAP BW/4HANA).
* **Shared Runtime Footprint & Environment Agnosticism:** Standardizes dependency management via shared runtime libraries and dynamic execution-context resolution, minimizing memory/disk overhead on host servers while maintaining seamless portability across development, staging, and scheduled production environments.
* **Unified Observability & Automated Verification:** Standardizes execution telemetry and machine-readable status contracts (`YAML` receipts, exit codes, SQL/wire tracing) for external enterprise schedulers (Control-M, Airflow, SAP PI/PO), backed by isolated unit and behavioral test suites.
* **Deterministic AI Guardrails & Governed Enrichment:** Integrates local LLM inference (`LangChain4j` + `Ollama`) strictly via declarative JSON Schema contracts, incremental dictionary caching with a 4-state moderation lifecycle (`MDM_Unit_Dictionary`), externalized YAML rule guardrails with hybrid bigram cosine/Levenshtein matching and lowercase/spacing enforcement (`NumericGuardrail`), multi-stage strict Cyrillic/lexical and LLM-as-a-Judge auditing (`MappingValidationService` + `UnitVerifierAgent`), and automated candidate rule discovery for prompt/config expansion (`UnknownRulesCollector`)—ensuring non-destructive, deterministic entity resolution without mutating volatile ERP staging tables.

---
## 🧪 Enterprise Testing & Verification Frameworks

Architectural designs are verified against rigorous automated quality control criteria utilizing isolated, fast-executing **JUnit 5** and **Mockito** test matrices:

* **Infrastructure Virtualization:** Completely eliminates file system dependencies, IO locks, and network latency friction by simulating OS-level behaviors using temporary disk sandboxes (`@TempDir`) and mocking heavy native vendor ecosystems.
* **Private Method Isolation:** Leverages Java Reflection API wrappers to run deep functional validations directly on private processing subroutines without polluting clean class interfaces.
* **Behavioral Verification:** Employs argument captors and static method interception (`Mockito.mockStatic`) to validate the construction of authorization headers and track in-memory business-key deduplication metrics before database writes occur.

---

## ✉ Contact & Collaboration

- **Telegram:** [@an_ekimenko](https://t.me)
- **Email:** [a.ekimenko@beloil.by](mailto:a.ekimenko@beloil.by) 

