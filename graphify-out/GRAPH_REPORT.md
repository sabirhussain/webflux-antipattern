# Graph Report - webflux-antipattern  (2027-01-02)

## Corpus Check
- 26 files · ~20,577 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary
- 801 nodes · 2303 edges · 46 communities (23 shown, 23 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 97 edges (avg confidence: 0.85)
- Token cost: 82,914 input · 0 output

## Community Hubs (Navigation)
- Test Assertion Imports
- JDBC Repository Imports
- Export Service Dependencies
- Parameterized Tests and Crypto Errors
- Integration Test Setup
- REST Controllers and OpenAPI
- Tenant Exceptions and Export Helper
- Unit Test Cases
- Profile Annotations and Hooks
- Web Filters and Components
- TenantContext Holder Tests
- Exception Handlers
- WebFlux Slice Tests
- Message Resource Endpoints
- Context Propagation Docs
- SchedulerConfig Beans
- UserServiceImpl Tests
- application.yaml Settings
- Export Repo Tests (Antipattern)
- Export Repo Tests (Recommended)
- TenantServiceImpl Tests
- User Export Service Doc
- JDBC Backpressure Doc
- CryptoService
- MessageResource Controller
- Filter Tests (Recommended)
- Docs Index
- Payment Synchronization Doc
- Filter Tests (Antipattern)
- Profiles and Package Layout
- Tenant Header and OpenAPI
- Application Entry Point
- Demand and Backpressure Concepts
- Blocking Flux Antipattern
- ThreadLocal Accessor Config
- Reactor Hooks Config
- Scheduler Load Test Script
- CreateTenantRequest DTO
- API Docs
- Swagger UI
- Thread-Local Propagation Doc
- Thread-Local Profile
- Maven Project

## God Nodes (most connected - your core abstractions)
1. `TenantContext` - 40 edges
2. `User` - 28 edges
3. `UserDto` - 22 edges
4. `UserExportServiceImpl` - 20 edges
5. `MessageResource_IT` - 19 edges
6. `CryptoService` - 18 edges
7. `AntiPattern` - 17 edges
8. `UserExportTestBase` - 17 edges
9. `Recommended` - 17 edges
10. `UserServiceImplTest` - 16 edges

## Surprising Connections (you probably didn't know these)
- `micrometer-context-propagation` --semantically_similar_to--> `Reactor Context (tenant propagation)`  [INFERRED] [semantically similar]
  docs/context-propagation.md → README.md
- `Blocked event loop (reactor.netty.ioWorkerCount=1 demo)` --semantically_similar_to--> `Antipattern 4: Blocking, eager, single-use Flux (Flux.fromStream)`  [INFERRED] [semantically similar]
  docs/imperative-synchronization.md → README.md
- `DeterministicSchedulerTestConfig` --conceptually_related_to--> `SchedulerConfig (bounded-elastic scheduler beans)`  [INFERRED]
  README.md → docs/package-layout.md
- `Why Reactor Context is still preferred` --rationale_for--> `Reactor Context (tenant propagation)`  [EXTRACTED]
  docs/context-propagation.md → README.md
- `Backpressure doc` --references--> `webflux-antipattern README`  [EXTRACTED]
  docs/backpressure.md → README.md

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Micrometer ThreadLocal context propagation setup** — docs_context_propagation_micrometer_context_propagation, docs_context_propagation_enable_automatic_context_propagation, docs_context_propagation_context_registry, docs_context_propagation_reactor_hooks_config, docs_context_propagation_context_propagation_config [EXTRACTED 1.00]
- **ThreadLocal tenant propagation antipatterns fixed by Reactor Context** — readme_threadlocal_request_scoped_state, readme_stale_pooled_thread_data, readme_eager_evaluation_per_subscription_state, readme_reactor_context, docs_package_layout_tenantcontextholder, docs_package_layout_tenantidentifierfilter [EXTRACTED 1.00]
- **User export backpressure-aware pipeline** — docs_backpressure_userexportresource, docs_backpressure_userexportserviceimpl, docs_backpressure_userexportrepositoryimpl, docs_backpressure_flux_usingwhen, docs_backpressure_flux_generate, docs_backpressure_publishon_prefetch, docs_backpressure_s3dummystorageservice [EXTRACTED 1.00]
- **Payment screening flow (PUT /payments)** — docs_imperative_synchronization_paymentresource, docs_imperative_synchronization_paymentscreeningservice, docs_imperative_synchronization_paymentservice, docs_imperative_synchronization_paymentexceptionhandler, docs_imperative_synchronization_fraudulentcardexception [EXTRACTED 1.00]

## Communities (46 total, 23 thin omitted)

### Community 0 - "Test Assertion Imports"
Cohesion: 0.07
Nodes (8): TenantContextHolder, TenantResourceTest, UserExportServiceImplTest, UserExportServiceImplTest, Constants, Fixtures, Stubs, UserExportTestBase

### Community 1 - "JDBC Repository Imports"
Cohesion: 0.06
Nodes (14): TenantDto, RepositoryException, Tenant, User, UserExportRepositoryImpl, UserCursor, UserExportRepositoryImpl, TenantRepository (+6 more)

### Community 2 - "Export Service Dependencies"
Cohesion: 0.10
Nodes (8): DataExportException, FileSystemHelper, PaymentScreeningServiceImpl, UserExportServiceImpl, PaymentScreeningServiceImpl, FileResources, UserExportServiceImpl, S3DummyStorageService

### Community 3 - "Parameterized Tests and Crypto Errors"
Cohesion: 0.07
Nodes (5): CryptoException, CryptoServiceTest, Decrypt, Encrypt, SuccessfulExportTests

### Community 4 - "Integration Test Setup"
Cohesion: 0.09
Nodes (11): AntipatternProfile, RecommendedProfile, UserExportResource_5xxError_IT, AntipatternProfile, RecommendedProfile, UserExportResource_IT, UserExportResourceTests, AntipatternProfile (+3 more)

### Community 5 - "REST Controllers and OpenAPI"
Cohesion: 0.09
Nodes (11): OpenAPIConfig, PaymentRequest, PaymentResult, S3File, PaymentResource, PaymentResource, UserExportResource, PaymentScreeningService (+3 more)

### Community 6 - "Tenant Exceptions and Export Helper"
Cohesion: 0.10
Nodes (9): UserDto, TenantContextMissingException, UserExportHelper, UserRepository, UserResource, UserServiceImpl, UserServiceImpl, UserService (+1 more)

### Community 7 - "Unit Test Cases"
Cohesion: 0.09
Nodes (5): TenantContextTest, TenantContextMissingExceptionTest, FailureExportTests, SuccessfulExportTests, FailureExportTests

### Community 8 - "Profile Annotations and Hooks"
Cohesion: 0.12
Nodes (9): AntiPattern, Recommended, ThreadLocalPropagation, ContextPropagationConfig, ReactorHooksConfig, AntiPatternTest, Sample, RecommendedTest (+1 more)

### Community 9 - "Web Filters and Components"
Cohesion: 0.19
Nodes (4): TenantIdentifierFilter, HeaderResolver, TenantIdentifierExclusionPolicy, TenantIdentifierFilter

### Community 10 - "TenantContext Holder Tests"
Cohesion: 0.18
Nodes (3): TenantContext, TenantContextHolderTest, UserServiceImplTest

### Community 11 - "Exception Handlers"
Cohesion: 0.14
Nodes (6): EntityNotFoundException, FraudulentCardException, EntityNotFoundExceptionHandler, PaymentExceptionHandler, ValidationExceptionHandler, SanctionedCustomerException

### Community 12 - "WebFlux Slice Tests"
Cohesion: 0.18
Nodes (3): MessageResource_IT, MessageResource_IT, MessageResourceTestConfiguration

### Community 14 - "Context Propagation Docs"
Cohesion: 0.21
Nodes (14): micrometer-context-propagation, ContextPropagationConfig (ThreadLocalAccessor), HeaderResolver, SchedulerConfig (bounded-elastic scheduler beans), TenantContext value object, TenantContextHolder (ThreadLocal holder), TenantIdentifierFilter (antipattern/recommended), UserServiceImpl (antipattern/recommended) (+6 more)

### Community 17 - "application.yaml Settings"
Cohesion: 0.17
Nodes (11): name, ddl-auto, mode, hibernate, default, spring, application, jpa (+3 more)

### Community 23 - "User Export Service Doc"
Cohesion: 0.25
Nodes (8): concatMap vs flatMap (shared non-thread-safe buffer), CSV injection protection / RFC 4180 quoting, EntityNotFoundException (tenant with no users), S3DummyStorageService, UserExportResource (POST /users/export), UserExportServiceImpl (antipattern/recommended), PaymentExceptionHandler (422 problem detail), EntityNotFoundExceptionHandler (global @RestControllerAdvice)

### Community 24 - "JDBC Backpressure Doc"
Cohesion: 0.25
Nodes (8): JDBC setFetchSize (app.jdbc.fetch-size), Flux.create (unbounded buffer), Flux.usingWhen JDBC resource cleanup, UserCursor.releaseResources, UserExportRepositoryImpl (antipattern/recommended), UserExportRepositoryImplTest (shouldOverFetchUsers / shouldNotOverFetchUsers), userExportServiceScheduler, RepositoryException / DataExportException

### Community 28 - "Docs Index"
Cohesion: 0.43
Nodes (7): Backpressure doc, Imperative synchronization doc, Package layout doc, ReactorHooksConfig (Hooks.enableAutomaticContextPropagation), @ThreadLocalPropagation profile marker, webflux-antipattern README, Configuring Thread Local Context Propagation (docs/context-propagation.md)

### Community 29 - "Payment Synchronization Doc"
Cohesion: 0.38
Nodes (7): Antipattern 5: CountDownLatch + AtomicReference imperative synchronization, Fail open on silence vs .timeout() fail closed, FraudulentCardException / SanctionedCustomerException, Mono.when(...).then(...) composition, PaymentResource (antipattern/recommended, PUT /payments), PaymentScreeningService (isFraudulent / isSanctioned), PaymentService (processPayment)

### Community 31 - "Profiles and Package Layout"
Cohesion: 0.33
Nodes (6): @AntiPattern / @Recommended profile annotations, Mirrored antipattern/recommended sub-packages, DeterministicSchedulerTestConfig, integration-tests Maven profile (Failsafe, _IT classes), Spring profiles: antipattern / recommended, UserResource_IT integration test

### Community 32 - "Tenant Header and OpenAPI"
Cohesion: 0.40
Nodes (5): OpenAPIConfig, TenantHeader reusable OpenAPI parameter, OpenAPIConfig, TenantIdentifierExclusionPolicy, X-Tenant-ID header

### Community 34 - "Demand and Backpressure Concepts"
Cohesion: 0.67
Nodes (4): Flux.generate (one row per request), Antipattern 6: Ignoring demand (no backpressure), publishOn(scheduler, FLUSH_INTERVAL) prefetch, Reactive Streams request(n) demand

### Community 35 - "Blocking Flux Antipattern"
Cohesion: 0.67
Nodes (4): Blocked event loop (reactor.netty.ioWorkerCount=1 demo), TenantServiceImpl (antipattern/recommended), Antipattern 4: Blocking, eager, single-use Flux (Flux.fromStream), TenantServiceImplTest

## Knowledge Gaps
- **26 isolated node(s):** `com.hcltech.sample.reactive:webflux-antipattern`, `micrometer-context-propagation`, `ContextPropagationConfig`, `ContextRegistry.registerThreadLocalAccessor (ThreadLocalAccessor)`, `Hooks.enableAutomaticContextPropagation` (+21 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 111 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **23 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `TenantContext` connect `TenantContext Holder Tests` to `Test Assertion Imports`, `REST Controllers and OpenAPI`, `Tenant Exceptions and Export Helper`, `Unit Test Cases`, `Web Filters and Components`, `UserServiceImpl Tests`, `Filter Tests (Recommended)`?**
  _High betweenness centrality (0.030) - this node is a cross-community bridge._
- **Are the 24 inferred relationships involving `TenantContext` (e.g. with `.filter()` and `.filter()`) actually correct?**
  _`TenantContext` has 24 INFERRED edges - model-reasoned connections that need verification._
- **What connects `com.hcltech.sample.reactive:webflux-antipattern`, `micrometer-context-propagation`, `ContextPropagationConfig` to the rest of the system?**
  _26 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Test Assertion Imports` be split into smaller, more focused modules?**
  _Cohesion score 0.06916354556803996 - nodes in this community are weakly interconnected._
- **Why does `User` connect `JDBC Repository Imports` to `Test Assertion Imports`, `UserServiceImpl Tests`, `TenantContext Holder Tests`, `Tenant Exceptions and Export Helper`?**
  _High betweenness centrality (0.025) - this node is a cross-community bridge._
- **Should `JDBC Repository Imports` be split into smaller, more focused modules?**
  _Cohesion score 0.056338028169014086 - nodes in this community are weakly interconnected._
- **Why does `UserExportServiceImpl` connect `Export Service Dependencies` to `Test Assertion Imports`, `Web Filters and Components`, `SchedulerConfig Beans`?**
  _High betweenness centrality (0.022) - this node is a cross-community bridge._