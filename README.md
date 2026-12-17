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

 ### [2. Deterministic-Guarded AI Master Data Entity Resolution Engine](https://github.com/an-ekimenko/LangChain4j_StEntityResolution)
*Target Systems: 1C ERP Staging | MS SQL Server | Local LLM (Ollama) | SAP BW/4HANA*

- **Architectural Challenge & Solution:** Volatile 1C ERP staging layers continuously ingest fragmented unit strings (e.g., `"к-т"`, `"туб. 15 мл"`, `"канстра 20лтр"`, `"бочЧк. 200л"`), breaking downstream analytical aggregations in **SAP BW/4HANA**. Designed and built **LangChain4j_StEntityResolution** in Java 17 and Google Guice 7—a deterministic-guarded AI integration service that normalizes raw unit variants into a centrally governed **MDM_Unit_Dictionary** reference table without relying on cloud APIs.
- **Key Architectural Highlights:**
  - **4-State Governance & Checkpointed Persistence:** Deduplicates raw strings against `MDM_Unit_Dictionary` before inference and manages mappings across four lifecycle states (`AUTO_VERIFIED`, `APPROVED`, `NEEDS_REVIEW` quarantine, `REJECTED`) with `ValidationReason` audit logs. Persists batches in transactional 50-record checkpoints via `HibernateBatchExecutor` with jittered exponential backoff.
  - **Structured Outputs & Externalized YAML Guardrails:** Enforces LangChain4j JSON Schema outputs (`qwen2.5:7b`, `temperature = 0.0`) audited by `NumericGuardrail`. Externalizes unit and packaging rules into `config/unit-rules.yml` and `config/container-rules.yml`, enforces composite structural signatures (`"1 шт"` &rarr; `"шт"`, `"1,5л"` &rarr; `"1,5 л"`, preserving `"+ смазка"`), and repairs container typos (`"канстра"` &rarr; `"канистра"`) via bigram cosine similarity and Levenshtein edit distance.
  - **Multi-Stage Verification & Rule Discovery:** Protects data integrity in `MappingValidationService` via strict Cyrillic checks (blocking `"паrа (2 шт)"`, `"comp"`), numeric and scale multiplier isolation (`тыс`, `млн`, `млрд`), Jaro-Winkler lexical similarity thresholds (`>= 0.72`), and single-letter unit protection (blocking `"лист"` &rarr; `"л"`). Non-trivial mappings undergo secondary semantic auditing via **LLM-as-a-Judge** (`UnitVerifierAgent`), while `UnknownRulesCollector` exports frequency-ranked YAML rule candidates (`*-candidates.yml`).
  - **Testing (`JUnit 5` & `Mockito`):** Isolated unit and pipeline behavioral test suite (`NumericGuardrailTest`, `MappingValidationServiceTest`, `EntityResolutionPipelineTest`) verifying signature splitting, lexical/numeric guardrails, dynamic prompt filtering, and quarantine routing via `ArgumentCaptor` and mock agents.

### 3. [High-Scale AI Nomenclature Entity Resolution Engine](https://github.com/an-ekimenko/LangChain4j_NomResolution.git)

*Target Systems: 1C ERP Staging | MS SQL Server (~652k MDM Catalogs) | Local LLM (Ollama) | SAP BW/4HANA*

- **Architectural Challenge & Solution:** Unstandardized 1C ERP product and fuel names arrive with inconsistent word order, abbreviations, missing classifier codes (`CGI` is `NULL` in ~50% of records), and registration lag—where raw items appear days before canonical cards are created in MDM. Designed and built **LangChain4j_NomResolution** in Java 17 and Google Guice 7—a hybrid information-retrieval and **LLM-as-a-Judge** service that resolves raw accounting entries against ~652,000 canonical goods (`MDMNomenclature`) and fuel (`NomenclatureOil`) records into **MDM_Nomenclature_Dictionary**.
- **Key Architectural Highlights:**
  - **Lock-Free In-Memory Inverted IDF Index (`NomenclatureIndex` & `IndexSnapshot`):** Indexes ~652,000 goods and fuel records into an immutable `IndexSnapshot` swapped atomically via `volatile`. Pairs `O(1)` exact normalized lookup with a two-stage retrieval pipeline: Stage 1 accumulates Inverse Document Frequency (`IDF`) weights across primitive `int[]` posting lists (with soft `CGI` classifier boosting), followed by Stage 2 hybrid reranking (**45%** weighted IDF Dice token overlap + **30%** Jaro-Winkler similarity + **25%** numeric/grade consistency).
  - **Domain-Aware Text Normalization & Self-Discovering Stop-Words (`TextNormalizer`):** Normalizes case, `ё -> е`, and dimension separators (`12х50` → `12x50`), preserves decimal dots strictly between digits, splits letter-digit boundaries (`М12х50`, `АИ92`), and applies lightweight Russian inflectional stemming for Cyrillic words `>= 5` chars (`"ступица"` / `"ступицы"` → `"ступиц"`). Externalizes stop-words into `config/stop-words.yml` and exports top-N frequent catalog tokens (`df` / `idf`) in ready-to-copy YAML format (`logs/stop-words-candidates.log`).
  - **5-State Governance & Deferred `REJECTED` Re-Evaluation:** Manages records across `AUTO_VERIFIED`, `NEEDS_REVIEW`, `APPROVED`, `REJECTED` (automated temporary rejection automatically re-evaluated on subsequent runs to catch newly registered MDM items), and `MANUALLY_REJECTED` (permanently excluded).
  - **Deterministic Packaging Guardrails & Resilient LLM Inference:** Blocks false matches between packaging/labels (`"Контрэтикетка Керосин 200 л"`) and actual products (`"Керосин КО-200л."`) even under LLM hallucinations, sanitizes quotes/backslashes in prompts, enforces compact JSON schemas (`qwen2.5:7b`, `repeatPenalty`), routes unparseable batches to `NEEDS_REVIEW` fallback, and persists database checkpoints via `HibernateBatchExecutor`.
  - **Testing (`JUnit 5` & `Mockito`):** Behavioral and ranking test suites (`NomenclatureIndexTest`, `NomenclatureResolutionServiceTest`) verifying multi-token industrial part ranking (`ТО-28А.02.00.940`), article suffix tolerance (`DC108-72` → `DC108-35`), and deterministic packaging/label guardrails.


### 4. Decoupled Spreadsheet & Analytical Ingestion Pipeline Suite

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

### 5. Resilient REST-to-PSA Enterprise Ingestion Agents Suite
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

### [6. Dynamic Cryptographic SSL/TLS Trust Store Hot-Swapping System](https://github.com/an-ekimenko/CryptoCertLoader)
*Target Systems: JVM Security Infrastructure (`cacerts`) | Corporate API Gateways | Distributed Integration Agents*

- **Architectural Challenge & Solution:** Frequent upstream SSL/TLS certificate rotations on corporate API gateways caused `PKIX path building failed` outages across scheduled ETL agents. Engineered **CryptoCertLoader** as a zero-dependency Java shared library (built purely on standard JDK `java.net.http.HttpClient` and `javax.net.ssl`) that programmatically intercepts remote certificate chains, updates the JVM `cacerts` truststore, and hot-swaps the active `SSLContext` at runtime without process restarts.
- **Solutions & Decoupling Highlights:**
  - **Authenticated Handshake Interception (`CertUpdater` Facade):** Exposes a clean Facade API that injects credentials directly into the initial handshake request—preventing strict enterprise gateways from dropping connections (`401`/`403`) before certificate inspection completes—while discarding response payloads immediately via `HttpResponse.BodyHandlers.discarding()` to prevent memory bloat.
  - **In-Memory `SSLContext` Hot-Swapping (`KeyStoreManager`):** Re-initializes and injects the updated `SSLContext` directly into active JVM memory on the fly so HTTP connection pools  immediately leverage renewed certificates without restarting services.
  - **Deterministic Aliasing & Transactional Rollback:** Generates unique certificate aliases from `X500Principal` signatures, automatically replaces expired local entries (`checkValidity`), and creates timestamped backups (`yyyyMMdd_HHmmss`) of `cacerts` prior to disk writes—triggering an immediate rollback on any I/O failure to protect JVM security integrity.

### [7. Self-Healing SAP BW/4HANA ETL Orchestration & DWH Maintenance Suite](https://github.com/an-ekimenko/SAP-BW4HANA-ETL-Orchestration)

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
├── LangChain4j_NomResolution/      # Hybrid IDF-index & LLM-as-a-Judge nomenclature resolution engine (~652k catalogs)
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

## ✉️ Contact & Collaboration

*   **Email:** [a.ekimenko@beloil.by]
*   **LinkedIn / Telegram:** [@an_ekimenko]
