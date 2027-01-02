# Scheduler misuse

`POST /messages?operation=encrypt` and `POST /messages?operation=decrypt` take a JSON body
(`dto.CryptoRequest`: `message` and `password`) and return the encrypted or decrypted text. The work
behind them is CPU-bound by design: `CryptoService` derives the key from the password with a deliberately
expensive key derivation, so each call keeps a core busy for a noticeable moment (about a quarter of a
second on a laptop) without waiting on any I/O. `GET /messages/ping` answers `pong` after 100ms and stands
in for any other, cheap request the server has to keep serving.

This is antipattern 7 in the [README](../README.md): the antipattern `resource.antipattern.MessageResource`
tries to move that work off the event loop with `subscribeOn(Schedulers.boundedElastic())`, which does not
move it; the fix `resource.recommended.MessageResource` uses `publishOn` with a scheduler sized for CPU
work. A Spring profile (`antipattern` or `recommended`) picks which one runs, as for the other pairs.

> `CryptoService` is written for this demo only; it is not a recommendation for production cryptography.

## The antipattern

```java
@PostMapping(params = "operation=encrypt", produces = MediaType.TEXT_PLAIN_VALUE)
public Mono<String> encryptMessage(@RequestBody @Valid Mono<CryptoRequest> request) {
    return request.map(req ->
                    cryptoService.encrypt(req.message(), req.password()))
            .subscribeOn(Schedulers.boundedElastic());
}
```

`decryptMessage` is the same with `cryptoService.decrypt(...)`. The intent is clear: do the expensive
work somewhere other than the event loop. It does not happen.

## Why it is wrong

1. **`subscribeOn` moves the subscription, not the work.** `subscribeOn` decides which thread
   *subscribes* to the source, and with it which thread sends the `request(n)` upstream. An operator such
   as `map` runs on whichever thread delivers the `onNext` signal to it. For `@RequestBody Mono<...>`, that
   signal comes from the HTTP body being read, which happens on a Reactor Netty event-loop thread. So
   `cryptoService.encrypt(...)` still runs on the event loop; the application log shows it:

   ```
   [ctor-http-nio-2] c.h.s.r.webflux.service.CryptoService : Starting message encryption...
   ```

   (`reactor-http-nio-N`, shortened by the log pattern.) `subscribeOn` only shifts work when the source
   itself produces its values on the subscribing thread, for example `Mono.fromCallable(...)` wrapping a
   blocking call (the fix for antipattern 4).
2. **It blocks the event loop with CPU work.** Reactor Netty runs a small, fixed number of event loops,
   and each one serves many connections. While one of them computes a key, every other request on it
   waits: here, `/ping` requests that need 100ms take seconds once encryption is under load; see
   [Try it](#try-it).
3. **Bounded-elastic is the wrong pool for CPU work anyway.** `Schedulers.boundedElastic()` is sized for
   *blocking I/O* (by default up to ten threads per core), because threads that wait cost little. Threads
   that compute do not wait: with more of them than cores they only take turns on the same cores, adding
   context switches and memory, not throughput. So even where `subscribeOn` does move the work, it is the
   wrong scheduler for this kind of work.

## The fix

```java
private final Scheduler cpuCoreScheduler;

@PostMapping(params = "operation=encrypt", produces = MediaType.TEXT_PLAIN_VALUE)
public Mono<String> encryptMessage(@RequestBody @Valid Mono<CryptoRequest> request) {
    return request.publishOn(cpuCoreScheduler).map(req ->
            cryptoService.encrypt(req.message(), req.password()));
}
```

- **`publishOn` moves the signals after it.** The body still arrives on the event loop, but `publishOn`
  hands each `onNext` to `cpuCoreScheduler`, so the `map` below it, and the encryption, runs on a
  `cpu-core-worker-N` thread. The event loop is free again as soon as it has handed the body over.
- **A parallel scheduler sized for CPU work.** `config.SchedulerConfig` declares it:

  ```java
  @Bean(destroyMethod = "dispose")
  Scheduler cpuCoreScheduler() {
      int cores = Math.max(1, Runtime.getRuntime().availableProcessors() / 2);
      return Schedulers.newParallel("cpu-core-worker", cores);
  }
  ```

  A parallel scheduler has a fixed number of threads, one per core it is allowed to use, so CPU-bound
  tasks queue instead of piling extra threads onto the cores. It gets half of the cores on purpose: the
  rest stays free for the Netty event loops, so the server keeps answering other requests while
  encryption runs flat out. Tune the fraction for your own workload.
- **Injected, not hard-coded.** The scheduler is a bean, like the other schedulers in `SchedulerConfig`,
  so a test can substitute its own; `MessageResourceTestConfiguration` does, and the recommended
  `MessageResource_IT#shouldRunEncryptMessageOnCpuWorkerThread` asserts the work ran on a
  `cpu-core-worker` thread.

### `subscribeOn` or `publishOn`

|                      | `subscribeOn(scheduler)`                                                                   | `publishOn(scheduler)`                                             |
|----------------------|--------------------------------------------------------------------------------------------|--------------------------------------------------------------------|
| What it moves        | The subscription, so the source's work if the source produces on the subscribing thread     | Every signal *after* it in the chain, whoever emitted it          |
| Position in chain    | Does not matter; affects the whole chain up to the source                                  | Matters; affects only the operators below it                       |
| Typical use          | Wrapping a blocking call: `Mono.fromCallable(...).subscribeOn(boundedElastic)`             | CPU-heavy processing of values that arrive on another thread       |
| Here                 | Has no effect: the HTTP body is emitted by the event loop                                  | Moves the encryption to `cpu-core-worker` threads                  |

Rule of thumb: **blocking I/O** → `fromCallable` + `subscribeOn` on a bounded-elastic scheduler;
**CPU-bound work on values already flowing** → `publishOn` on a parallel scheduler sized to the cores.

## Try it

Start either profile. `/messages` is in `TenantIdentifierExclusionPolicy`, so no `X-Tenant-ID` header is
needed:

```bash
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=antipattern
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=recommended
```

Encrypt a message, then decrypt what came back:

```bash
curl -s -X POST -H 'Content-Type: application/json' \
  -d '{"message":"hello","password":"pw"}' 'localhost:8080/messages?operation=encrypt'

curl -s -X POST -H 'Content-Type: application/json' \
  -d '{"message":"<the encrypted text>","password":"pw"}' 'localhost:8080/messages?operation=decrypt'
```

In the application log, the thread on the `Starting message encryption...` line is an event-loop thread
(`ctor-http-nio-N`) under `antipattern` and `cpu-core-worker-N` under `recommended`.

**From Swagger UI.** The endpoints are also listed in [Swagger UI](api-docs.md) (`/swagger-ui.html`),
under `message-resource`, in both profiles. OpenAPI allows one operation per path and method, so the two
handlers appear as a single `POST /messages` with a required `operation` query parameter: a drop-down of
`encrypt` and `decrypt`, defaulting to `encrypt`. Choosing `decrypt` still reaches `decryptMessage`,
because the server routes on the parameter's value. `config.OpenAPIConfig` declares that parameter once,
as `CryptoOperation`, and both `MessageResource` variants reference it on `encryptMessage`:

```java
@Operation(parameters = {@Parameter(ref = "#/components/parameters/CryptoOperation")})
```

The request body is shown as `CryptoRequest` (both fields required) and the response as `text/plain`.
No `X-Tenant-ID` header is declared, because `/messages` does not need one. As for the other endpoints,
only the `200` response is listed, not the `400`, `422` or `500` described below.

A blank or missing `message` or `password` answers `422` with a `Validation Error` problem detail
(`exception.handler.ValidationExceptionHandler`); an unknown `operation` answers `400`. A failure inside
`CryptoService` (`exception.CryptoException`, for example a wrong password on decrypt) answers `500`.

**Under load.** `scripts/load_test_scheduler.sh` needs [hey](hey-install.md). With the app running, run
it from the project root:

```bash
bash scripts/load_test_scheduler.sh
```

It sends, at the same time, 50 concurrent encrypt requests for 20s and 100 concurrent `/ping` requests for
15s, then prints both `hey` reports (also saved under `target/out/`). Compare the **Ping** report between
the two profiles:

- **`antipattern`:** `/ping` slows down dramatically. Its average and slowest times climb from 100ms into
  seconds, and it completes only a small fraction of the requests it otherwise would, because the event
  loops are busy encrypting.
- **`recommended`:** `/ping` stays close to its 100ms, and its requests/sec stay high, while encryption
  runs on `cpu-core-worker` threads.

The **Encrypt** report may look *better* under `antipattern`: there, every event loop encrypts, while the
recommended version uses only half of the cores for it. That is the trade-off the fix makes on purpose:
a bounded amount of CPU for the expensive endpoint, in exchange for a server that keeps answering
everything else. Exact numbers depend on the machine.

## Where in the code

- `resource.antipattern.MessageResource` / `resource.recommended.MessageResource` - the two `/messages`
  controllers (encrypt, decrypt, ping).
- `service.CryptoService` - the CPU-bound encryption and decryption, shared by both profiles.
- `dto.CryptoRequest` - the request body; both fields are `@NotBlank`.
- `config.SchedulerConfig#cpuCoreScheduler` - the parallel scheduler used by the fix.
- `exception.CryptoException` - wraps a failure inside `CryptoService`.
- `exception.handler.ValidationExceptionHandler` - maps a failed `@Valid` check to `422`.
- `config.OpenAPIConfig` - declares the `CryptoOperation` parameter (`operation`: `encrypt` or `decrypt`)
  that the `POST /messages` operation references in the OpenAPI document.
- `scripts/load_test_scheduler.sh` - the load test above.
- Tests: `resource/antipattern/MessageResource_IT` and `resource/recommended/MessageResource_IT`
  (`@WebFluxTest`, `CryptoService` mocked); the recommended one checks the thread. `service/CryptoServiceTest`
  covers `CryptoService` itself.
