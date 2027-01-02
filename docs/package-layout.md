# Package layout

Antipattern/recommended pairs sit in mirrored `antipattern` / `recommended` sub-packages. Two
`@Profile`-gated annotations, `@AntiPattern` and `@Recommended`, select them by profile. Both tenant
filters run at `@Order(Ordered.HIGHEST_PRECEDENCE)`, read the `X-Tenant-ID` header, and answer
`400 Bad Request` if it is missing, blank or not a number.

| Pair                                                            | Antipattern                                                                                                | Recommended                                                                                                  |
|-----------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------|
| `filter.{antipattern,recommended}.TenantIdentifierFilter`       | Stores the tenant in `ctx.TenantContextHolder` (a `ThreadLocal`).                                          | Puts it on the Reactor `Context` with `contextWrite(...)`.                                                   |
| `service.{antipattern,recommended}.UserServiceImpl`             | Reads the `ThreadLocal` and subscribes on a pooled scheduler; `getUser` resolves the tenant eagerly.       | Reads the tenant lazily from the Reactor `Context`; blocking repository calls run on `userServiceScheduler`. |
| `service.{antipattern,recommended}.TenantServiceImpl`           | See antipattern 4.                                                                                         | `Mono.fromCallable(findAll)` on `tenantServiceScheduler`.                                                    |
| `resource.{antipattern,recommended}.PaymentResource`            | Blocks on a `CountDownLatch` until both checks finish; see [antipattern 5](imperative-synchronization.md). | `Mono.when(...)` over both checks, then `.then(...)` the payment; nothing blocks.                            |
| `service.{antipattern,recommended}.PaymentScreeningServiceImpl` | A positive result is a `true` value that the caller has to inspect.                                        | A positive result is an error: `FraudulentCardException` or `SanctionedCustomerException`.                   |
| `repository.{antipattern,recommended}.UserExportRepositoryImpl` | `Flux.create` pushes every row whatever the demand; see [antipattern 6](backpressure.md).                  | `Flux.usingWhen` over `Flux.generate`: one row per request, JDBC cleanup on complete, error or cancel.       |
| `service.{antipattern,recommended}.UserExportServiceImpl`       | Reads the tenant from the `ThreadLocal`; consumes the unbounded source with `flatMap`.                     | Reads the tenant from the Reactor `Context`; `concatMap` one row at a time.                                  |
| `resource.{antipattern,recommended}.MessageResource`            | `subscribeOn(boundedElastic)`: the encryption still runs on the event loop; see [antipattern 7](scheduler-misuse.md). | `publishOn(cpuCoreScheduler)`: the encryption runs on a parallel scheduler sized for CPU work.       |

Shared classes:

- `filter.policy.TenantIdentifierExclusionPolicy` - paths that skip the tenant check: `/swagger-ui`,
  `/swagger-ui.html`, `/v3/api-docs`, `/actuator`, `/tenants` and `/messages` (prefix match, hard-coded
  for now).
- `filter.HeaderResolver` - reads a request header; a missing or blank value counts as absent.
- `ctx.TenantContext` - the tenant value object (on the recommended path, it is what is stored in the
  Reactor `Context`). `ctx.TenantContextHolder` - the `ThreadLocal` holder, used only by antipattern code.
- `resource` - thin controllers `UserResource`, `TenantResource` and `UserExportResource`. `/tenants` is
  excluded, so it works without the header; `/users` and `POST /users/export` need it. `UserResource`
  answers `404 Not Found` when the tenant has no such user. `UserExportResource` is the one controller
  shared by both profiles: it answers `201 Created` with the upload's `Location`, and the profile picks
  the service behind it. For a tenant with no users, `recommended` answers `404 Not Found` and
  `antipattern` uploads a header-only CSV and answers `201`.
- `service.UserExportService` and `repository.UserExportRepository` - the contracts of the export:
  `exportUsersAsCsv(fileName)` returns the `dto.S3File` of the upload, `findAllByTenantId(tenantId)` returns
  the rows as a `Flux<User>`. `service.S3DummyStorageService` is a stub that takes the temp file's `Path`
  (500 ms, then an `s3://dummy-bucket/...` URL); `helper.FileSystemHelper` writes the CSV file as
  CRLF-terminated records, splitting a record that is larger than the write buffer across flushes, and
  `helper.UserExportHelper` escapes its fields (RFC 4180) and prefixes a `'` to a field that starts with
  `=`, `+`, `-`, `@`, tab or CR, so a spreadsheet does not read it as a formula. Only the recommended
  variants wrap failures, in `exception.RepositoryException` (opening the cursor or mapping a row) and
  `exception.DataExportException` (writing the file). See [Backpressure](backpressure.md).
- `exception.EntityNotFoundException` - thrown only by the recommended `UserExportServiceImpl`, when the
  tenant has no users. `exception.handler.EntityNotFoundExceptionHandler`, a global `@RestControllerAdvice`
  that is not profile-gated, turns it into a `404` problem detail titled `Entity Not Found`.
- `service.PaymentScreeningService` - the contract of the two payment checks, `isFraudulent(cardNumber)`
  and `isSanctioned(customerId)`, each a `Mono<Boolean>`. Both `PaymentScreeningServiceImpl` variants are
  stubs: each call takes 1s (`Mono.delay`), an even card number counts as fraudulent and a customer id
  starting with `bot` as sanctioned. `service.PaymentService` - simulates processing the payment (also 1s).
- `dto.PaymentRequest` / `dto.PaymentResult` - the body of `PUT /payments` and its response. Like `/users`,
  the endpoint needs the `X-Tenant-ID` header; a denied payment answers `422 Unprocessable Content`.
- `exception.FraudulentCardException` / `exception.SanctionedCustomerException` - thrown only by the
  recommended `PaymentScreeningServiceImpl`; `exception.handler.PaymentExceptionHandler` turns each into a
  `422` problem detail with its own title. The antipattern `PaymentResource` raises the `422` itself, with
  the same message for every kind of failure.
- `config.SchedulerConfig` - declares three owned bounded-elastic pools as beans, `userServiceScheduler`,
  `tenantServiceScheduler` and `userExportServiceScheduler` (`Schedulers.newBoundedElastic(10, 1_000, ...)`:
  up to 10 threads and 1,000 queued tasks), disposed with the context. They are injected, not hard-coded,
  into both `UserServiceImpl` variants, the recommended `TenantServiceImpl`, and both variants of the
  export service and repository, so tests can substitute their own scheduler. A fourth bean,
  `cpuCoreScheduler`, is a parallel scheduler (`Schedulers.newParallel("cpu-core-worker", ...)`) with half
  as many threads as available cores (at least one), for CPU-bound work; the recommended `MessageResource` uses it.
- `service.CryptoService` - the deliberately CPU-heavy encryption and decryption behind `POST /messages`,
  shared by both `MessageResource` variants (demo code, not production cryptography). `dto.CryptoRequest`
  is its request body (`message` and `password`, both `@NotBlank`); `exception.CryptoException` wraps a
  failure inside it and answers `500`. `exception.handler.ValidationExceptionHandler`, a global
  `@RestControllerAdvice`, turns a failed `@Valid` check into a `422` problem detail titled
  `Validation Error`, with the failing fields. See [Scheduler misuse](scheduler-misuse.md).
- `config.OpenAPIConfig` - declares the `X-Tenant-ID` OpenAPI parameter; see
  [API docs and Swagger UI](api-docs.md).
- `annotation.AntiPattern` / `annotation.Recommended` - the two profile markers; `AntiPatternTest` and
  `RecommendedTest` only check the profile name.
- `annotation.ThreadLocalPropagation` - a third profile marker, for `thread-local-propagation`. It gates
  `config.ReactorHooksConfig`, which calls `Hooks.enableAutomaticContextPropagation()`, and
  `config.ContextPropagationConfig`, which registers a `ThreadLocalAccessor` for
  `ctx.TenantContextHolder`; see [Configuring Thread Local Context Propagation](context-propagation.md).
