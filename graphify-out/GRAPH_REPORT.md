# Graph Report - webflux-antipattern (2026-12-22)

## Corpus Check

- 56 files · ~18,935 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary

- 733 nodes · 2116 edges · 34 communities (21 shown, 13 thin omitted)
- Extraction: 91% EXTRACTED · 9% INFERRED · 0% AMBIGUOUS · INFERRED: 182 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)

- Main Source and Framework Imports
- Test and Filter Hub
- Export Test Helpers
- Integration Tests (_IT)
- Config, Annotations and Schedulers
- Tenant Context and Stale-Thread Tests
- Export Service and Helpers
- Export Repository (JDBC)
- Tenant Filters and User Service
- Exceptions and Payment Screening
- TenantContext Unit Tests
- Antipatterns 1-3 and Reactor Context
- Backpressure Concepts (Doc)
- Export Service Doc and 404 Behaviour
- Profiles and Context Propagation Docs
- Payment Synchronization (Doc)
- application.yaml Settings
- Profile Annotation Tests
- Docs Index and Cross-References
- Tenant Header and OpenAPI
- TenantService Tests (Recommended)
- UserService Tests (Recommended)
- Export Repository Tests (Antipattern)
- Export Repository Tests (Recommended)
- TenantService Tests (Antipattern)
- Antipattern 4: Blocking Flux
- Tenant Filter Tests (Antipattern)
- Tenant Filter Tests (Recommended)
- UserResource Unit Tests
- Application Entry Point
- Stray Test.java
- CreateTenantRequest DTO
- Maven pom Project

## God Nodes (most connected - your core abstractions)

1. `UserExportTestBase` - 21 edges
2. `UserExportServiceImpl` - 20 edges
3. `S3File` - 19 edges
4. `UserServiceImplTest` - 16 edges
5. `User` - 15 edges
6. `UserExportRepositoryImpl` - 15 edges
7. `SuccessfulExportTests` - 15 edges
8. `UserServiceImplTest` - 14 edges
9. `UserExportServiceImpl` - 14 edges
10. `UserServiceImpl` - 14 edges

## Surprising Connections (you probably didn't know these)

- `Antipattern 4: Blocking, eager, single-use Flux` --semantically_similar_to-->
  `CountDownLatch and AtomicReference coordination`  [INFERRED] [semantically similar]
  README.md → docs/imperative-synchronization.md
- `micrometer-context-propagation` --semantically_similar_to--> `Reactor Context`  [INFERRED] [semantically similar]
  docs/context-propagation.md → README.md
- `TenantIdentifierFilter (antipattern)` --calls--> `HeaderResolver`  [INFERRED]
  README.md → docs/package-layout.md
- `README (webflux-antipattern)` --references--> `Configuring Thread Local Context Propagation (doc)`  [EXTRACTED]
  README.md → docs/context-propagation.md
- `micrometer-context-propagation` --conceptually_related_to-->
  `Antipattern 1: ThreadLocal for request-scoped state`  [INFERRED]
  docs/context-propagation.md → README.md

## Import Cycles

- None detected.

## Hyperedges (group relationships)

- **Six WebFlux antipatterns each paired with a recommended fix** — readme_threadlocal_antipattern,
  readme_stale_pooled_thread_antipattern, readme_eager_evaluation_antipattern, readme_blocking_eager_flux_antipattern,
  readme_imperative_synchronization_antipattern, readme_no_backpressure_antipattern [EXTRACTED 1.00]
- **Demand-driven export pipeline (generate, usingWhen, limitRate, concatMap)** — docs_backpressure_flux_generate,
  docs_backpressure_flux_usingwhen, docs_backpressure_limitrate, docs_backpressure_concatmap,
  docs_backpressure_user_export_repository_recommended [EXTRACTED 1.00]
- **Micrometer ThreadLocal context propagation setup** — docs_context_propagation_micrometer_context_propagation,
  docs_context_propagation_enable_automatic_context_propagation, docs_context_propagation_context_registry,
  docs_context_propagation_reactor_hooks_config, docs_context_propagation_context_propagation_config [EXTRACTED 1.00]

## Communities (34 total, 13 thin omitted)

### Community 0 - "Main Source and Framework Imports"

Cohesion: 0.05
Nodes (20): PaymentRequest, PaymentResult, S3File, TenantDto, PaymentResource, PaymentResource, TenantResource,
UserExportResource (+12 more)

### Community 1 - "Test and Filter Hub"

Cohesion: 0.07
Nodes (5): UserDto, TenantContextMissingException, HeaderResolver, UserExportServiceImplTest, UserExportServiceImplTest

### Community 2 - "Export Test Helpers"

Cohesion: 0.10
Nodes (9): FailureExportTests, SuccessfulExportTests, FailureExportTests, SuccessfulExportTests, Constants, Fixtures,
Stubs, UserExportTestBase (+1 more)

### Community 3 - "Integration Tests (_IT)"

Cohesion: 0.08
Nodes (11): AntipatternProfile, RecommendedProfile, UserExportResource_5xxError_IT, AntipatternProfile,
RecommendedProfile, UserExportResource_IT, UserExportResourceTests, AntipatternProfile (+3 more)

### Community 4 - "Config, Annotations and Schedulers"

Cohesion: 0.11
Nodes (8): AntiPattern, Recommended, ThreadLocalPropagation, ContextPropagationConfig, OpenAPIConfig,
ReactorHooksConfig, SchedulerConfig, DeterministicSchedulerTestConfig

### Community 5 - "Tenant Context and Stale-Thread Tests"

Cohesion: 0.12
Nodes (7): TenantContext, TenantContextHolder, Tenant, User, TenantRepository, UserRepository, UserServiceImplTest

### Community 6 - "Export Service and Helpers"

Cohesion: 0.14
Nodes (7): DataExportException, FileSystemHelper, UserExportHelper, UserExportServiceImpl, FileResources,
UserExportServiceImpl, S3DummyStorageService

### Community 7 - "Export Repository (JDBC)"

Cohesion: 0.14
Nodes (5): RepositoryException, UserExportRepositoryImpl, UserCursor, UserExportRepositoryImpl, UserExportRepository

### Community 8 - "Tenant Filters and User Service"

Cohesion: 0.19
Nodes (3): TenantIdentifierFilter, TenantIdentifierExclusionPolicy, TenantIdentifierFilter

### Community 9 - "Exceptions and Payment Screening"

Cohesion: 0.15
Nodes (6): EntityNotFoundException, FraudulentCardException, EntityNotFoundExceptionHandler, PaymentExceptionHandler,
SanctionedCustomerException, PaymentScreeningServiceImpl

### Community 10 - "TenantContext Unit Tests"

Cohesion: 0.16
Nodes (3): TenantContextHolderTest, TenantContextTest, TenantContextMissingExceptionTest

### Community 11 - "Antipatterns 1-3 and Reactor Context"

Cohesion: 0.16
Nodes (12): micrometer-context-propagation, SchedulerConfig (bounded-elastic scheduler beans), TenantContext (value
object), TenantContextHolder (ThreadLocal holder), UserServiceImpl (recommended), Mono.deferContextual,
TenantContextMissingException, recommended UserServiceImplTest#shouldNotLeakTenantAcrossReusedWorkerThread (+4 more)

### Community 12 - "Backpressure Concepts (Doc)"

Cohesion: 0.19
Nodes (9): JDBC fetch size hint (app.jdbc.fetch-size), Slow consumer experiment (publishOn, 50 ms per row, 100,000
rows), recommended UserExportRepositoryImplTest#shouldNotOverFetchUsers, antipattern
UserExportRepositoryImplTest#shouldOverFetchUsers, UserCursor (releaseResources), UserExportRepositoryImpl
(antipattern), UserExportRepositoryImpl (recommended), RepositoryException (+1 more)

### Community 13 - "Export Service Doc and 404 Behaviour"

Cohesion: 0.21
Nodes (13): CSV injection protection, Tenant with no users: profile difference, EntityNotFoundException,
EntityNotFoundExceptionHandler, FileSystemHelper, S3DummyStorageService, S3File (dto), UserExportHelper (+5 more)

### Community 14 - "Profiles and Context Propagation Docs"

Cohesion: 0.18
Nodes (12): ContextPropagationConfig, ContextRegistry.registerThreadLocalAccessor (ThreadLocalAccessor),
Hooks.enableAutomaticContextPropagation, ReactorHooksConfig, thread-local-propagation profile, @AntiPattern profile
annotation, Mirrored antipattern/recommended package pairs, @Recommended profile annotation (+4 more)

### Community 15 - "Payment Synchronization (Doc)"

Cohesion: 0.24
Nodes (8): Blocked event loop experiment (ioWorkerCount=1), PaymentRequest (dto), PaymentResource (antipattern),
PaymentResource (recommended), PaymentResult (dto), PaymentScreeningService (Mono<Boolean> contract),
PaymentScreeningServiceImpl (antipattern), PaymentService

### Community 16 - "application.yaml Settings"

Cohesion: 0.17
Nodes (11): name, ddl-auto, mode, hibernate, default, spring, application, jpa (+3 more)

### Community 17 - "Profile Annotation Tests"

Cohesion: 0.22
Nodes (4): AntiPatternTest, Sample, RecommendedTest, Sample

### Community 18 - "Docs Index and Cross-References"

Cohesion: 0.31
Nodes (10): API docs and Swagger UI, Backpressure (doc), Configuring Thread Local Context Propagation (doc), Imperative
synchronization (doc), FraudulentCardException, PaymentExceptionHandler, PaymentScreeningServiceImpl (recommended),
SanctionedCustomerException (+2 more)

### Community 19 - "Tenant Header and OpenAPI"

Cohesion: 0.27
Nodes (10): OpenAPIConfig, springdoc OpenAPI document and Swagger UI, TenantHeader reusable OpenAPI parameter,
HeaderResolver, TenantIdentifierExclusionPolicy, TenantIdentifierFilter (recommended), TenantResource, UserResource (+2
more)

### Community 26 - "Antipattern 4: Blocking Flux"

Cohesion: 0.29
Nodes (6): TenantServiceImpl (recommended), Mono.fromCallable with subscribeOn, TenantServiceImpl (antipattern),
TenantServiceImplTest#shouldCallRepositoryBeforeSubscription,
TenantServiceImplTest#shouldFailSecondSubscriptionOnGetAllTenants, recommended
TenantServiceImplTest#shouldNotCallRepositoryIfNotSubscribed

## Knowledge Gaps

- **24 isolated node(s):** `com.hcltech.sample.reactive:webflux-antipattern`, `TenantServiceImpl (antipattern)`,
  `UserServiceImplTest#shouldReturnErrorEvenWhenTenantContextIsSetOnCallingThread`,
  `UserServiceImplTest#shouldReturnStaleTenantIdWhenPooledWorkerThreadIsReusedAcrossRequests`,
  `UserServiceImplTest#shouldResolveTenantIdEagerlyAtCallTimeNotAtSubscriptionTime` (+19 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 89 node(s) total
  have ≤1 connection when file, concept and rationale nodes are included.)
- **13 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions

_Questions this graph is uniquely positioned to answer:_

- **Why does `S3File` connect `Main Source and Framework Imports` to `Test and Filter Hub`, `Export Test Helpers`,
  `Export Service and Helpers`?**
  _High betweenness centrality (0.020) - this node is a cross-community bridge._
- **What connects `com.hcltech.sample.reactive:webflux-antipattern`, `TenantServiceImpl (antipattern)`,
  `UserServiceImplTest#shouldReturnErrorEvenWhenTenantContextIsSetOnCallingThread` to the rest of the system?**
  _24 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Main Source and Framework Imports` be split into smaller, more focused modules?**
  _Cohesion score 0.052019044260271555 - nodes in this community are weakly interconnected._
- **Why does `UserExportServiceImpl` connect `Export Service and Helpers` to `Main Source and Framework Imports`,
  `Test and Filter Hub`, `Config, Annotations and Schedulers`, `Export Repository (JDBC)`,
  `Tenant Filters and User Service`?**
  _High betweenness centrality (0.019) - this node is a cross-community bridge._
- **Should `Test and Filter Hub` be split into smaller, more focused modules?**
  _Cohesion score 0.06741573033707865 - nodes in this community are weakly interconnected._
- **Why does `UserExportTestBase` connect `Export Test Helpers` to `Main Source and Framework Imports`,
  `Test and Filter Hub`, `Config, Annotations and Schedulers`, `Export Service and Helpers`,
  `Export Repository (JDBC)`?**
  _High betweenness centrality (0.018) - this node is a cross-community bridge._
- **Should `Export Test Helpers` be split into smaller, more focused modules?**
  _Cohesion score 0.10119047619047619 - nodes in this community are weakly interconnected._