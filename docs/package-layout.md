# Package layout

Antipattern/recommended pairs sit in mirrored `antipattern` / `recommended` sub-packages. Two
`@Profile`-gated annotations, `@AntiPattern` and `@Recommended`, select them by profile. Both tenant
filters run at `@Order(Ordered.HIGHEST_PRECEDENCE)`, read the `X-Tenant-ID` header, and answer
`400 Bad Request` if it is missing, blank or not a number.

| Pair                                                              | Antipattern                                                                                                | Recommended                                                                                                  |
|-------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------|
| `filter.{antipattern,recommended}.TenantIdentifierFilter`         | Stores the tenant in `ctx.TenantContextHolder` (a `ThreadLocal`).                                          | Puts it on the Reactor `Context` with `contextWrite(...)`.                                                   |
| `service.{antipattern,recommended}.UserServiceImpl`               | Reads the `ThreadLocal` and subscribes on a pooled scheduler; `getUser` resolves the tenant eagerly.       | Reads the tenant lazily from the Reactor `Context`; blocking repository calls run on `userServiceScheduler`. |
| `service.{antipattern,recommended}.TenantServiceImpl`             | See antipattern 4.                                                                                         | `Mono.fromCallable(findAll)` on `tenantServiceScheduler`.                                                    |
| `resource.{antipattern,recommended}.PaymentResource`              | Blocks on a `CountDownLatch` until both checks finish; see [antipattern 5](imperative-synchronization.md). | `Mono.when(...)` over both checks, then `.then(...)` the payment; nothing blocks.                            |
| `service.{antipattern,recommended}.PaymentScreeningServiceImpl`   | A positive result is a `true` value that the caller has to inspect.                                        | A positive result is an error: `FraudulentCardException` or `SanctionedCustomerException`.                   |
| `{service,resource}.antipattern.UserExport{ServiceImpl,Resource}` | `GET /users/export`: eager `ThreadLocal` read, blocking repository call, whole CSV buffered in memory.     | No counterpart yet: under `recommended`, `/users/export` falls into `/users/{userId}` and answers `400`.     |

Shared classes:

- `filter.policy.TenantIdentifierExclusionPolicy` - paths that skip the tenant check: `/swagger-ui`,
  `/swagger-ui.html`, `/v3/api-docs`, `/actuator` and `/tenants` (prefix match, hard-coded for now).
- `filter.HeaderResolver` - reads a request header; a missing or blank value counts as absent.
- `ctx.TenantContext` - the tenant value object (on the recommended path, it is what is stored in the
  Reactor `Context`). `ctx.TenantContextHolder` - the `ThreadLocal` holder, used only by antipattern code.
- `resource` - thin controllers `UserResource` and `TenantResource`. `/tenants` is excluded, so it works
  without the header; `/users` needs it. `UserResource` answers `404 Not Found` when the tenant has no
  such user.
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
- `config.SchedulerConfig` - declares two owned bounded-elastic pools as beans, `userServiceScheduler`
  and `tenantServiceScheduler` (`Schedulers.newBoundedElastic(10, 1_000, ...)`: up to 10 threads and
  1,000 queued tasks), disposed with the context. They are injected, not hard-coded, into both
  `UserServiceImpl` variants and the recommended `TenantServiceImpl`, so tests can substitute their
  own scheduler.
- `config.OpenAPIConfig` - declares the `X-Tenant-ID` OpenAPI parameter; see
  [API docs and Swagger UI](api-docs.md).
- `annotation.AntiPattern` / `annotation.Recommended` - the two profile markers; `AntiPatternTest` and
  `RecommendedTest` only check the profile name.
- `annotation.ThreadLocalPropagation` - a third profile marker, for `thread-local-propagation`. It gates
  `config.ReactorHooksConfig`, which calls `Hooks.enableAutomaticContextPropagation()`, and
  `config.ContextPropagationConfig`, which registers a `ThreadLocalAccessor` for
  `ctx.TenantContextHolder`; see [Configuring Thread Local Context Propagation](context-propagation.md).
