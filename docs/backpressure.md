# Backpressure

`POST /users/export` writes one tenant's users to a CSV file and uploads it. The rows come from a
`Flux<User>` over a JDBC `ResultSet`. This is antipattern 6 in the [README](../README.md): the antipattern
`repository.antipattern.UserExportRepositoryImpl` produces rows without looking at how many the consumer
has asked for; the fix `repository.recommended.UserExportRepositoryImpl` produces a row only when one is
requested. `resource.UserExportResource` is shared by both. A Spring profile (`antipattern` or
`recommended`) picks the repository and the `UserExportServiceImpl` that consumes it, as for the other
pairs.

Backpressure is how a consumer says how much it can take: a Reactive Streams subscriber calls
`request(n)`, and a well-behaved publisher emits no more than that. A publisher that ignores `request(n)`
can run ahead of its consumer, and whatever the consumer has not taken has to be held somewhere.

## The antipattern

Trimmed; the connection handling and the other columns are omitted.

```java
// UserExportRepositoryImpl
return Flux.<User>create(sink -> {
    // ... open the connection, prepare the statement, executeQuery()
    while (!sink.isCancelled() && rs.next()) {
        User user = new User();
        user.setId(rs.getLong("id"));
        // ... the other columns
        sink.next(user);              // pushed whether or not anyone asked for it
    }
    sink.complete();
    // ... close the ResultSet, statement and connection in finally
}).subscribeOn(userExportServiceScheduler);
```

```java
// UserExportServiceImpl
return userExportRepository.findAllByTenantId(tenantId)
    .map(UserDto::from)
    .flatMap(user -> Mono.fromCallable(() -> {
        fileSystemHelper.writeLine(channel, buffer, userExportHelper.toCsv(user));
        // ... flush every 1,000 records
        return true;
    }))
    .then(/* final flush */);
```

The loop's only check is for cancellation. The consumer's `request(n)` never reaches it.

## Why it is wrong

1. **Demand is never consulted.** `Flux.create` without an `OverflowStrategy` argument buffers: a row
   pushed while the downstream has no demand is queued, and the queue has no bound. The loop never reads
   `sink.requestedFromDownstream()` and registers no `sink.onRequest(...)`, so the producer runs at the
   speed of `ResultSet.next()`, not of the consumer.
2. **Memory follows the result, not a limit.** Whatever the consumer has not taken sits in that queue. A
   large tenant read by a consumer that is slower than the database ends with the whole result in the
   heap, and possibly an `OutOfMemoryError`. Nothing in the code or the logs warns you before it does.
   See [Try it](#try-it) for the numbers.
3. **The demo hides it over HTTP.** The service's `flatMap` runs each `Mono.fromCallable` on the producer's
   own thread, so a row is written to the file before the next one is read and the queue stays empty. A
   tenant also has only about 136 rows, below the 1,000-row flush interval. The flaw is latent: it shows
   as soon as the consumer is slower than the producer and runs on another thread (a `publishOn`, a remote
   call per row). The checks under [Try it](#try-it) show it at the repository level; nothing here
   reproduces an `OutOfMemoryError`.
4. **`flatMap` assumes the work stays synchronous.** `flatMap` allows up to 256 inner publishers at once,
   but `buffer` and `unflushedRecords` are shared and not thread-safe. It works only because each inner
   `Mono` finishes inside `onNext`. `concatMap` states the one-at-a-time intent.
5. **No fetch size.** `setFetchSize` is never called, so how many rows the driver pulls per round trip is
   left to its default.

## The fix

Trimmed; error handling is omitted.

```java
// UserExportRepositoryImpl
return Flux.usingWhen(
    openUserCursor(tenantId),                      // opens the ResultSet when subscribed to
    cursor ->Flux.<User> generate(sink -> {        // called once per requested row
        if(!cursor.next()) {
            sink.complete();
            return;
        }

        sink.next(toUser(cursor.current()));
    }),
    UserCursor::releaseResources                   // on complete, error or cancel
).subscribeOn(userExportServiceScheduler);
```

```java
// UserExportServiceImpl
userExportRepository.findAllByTenantId(tenantId)
        .limitRate(FLUSH_INTERVAL)                     // ask upstream for 1,000 rows at a time
        .switchIfEmpty(Flux.error(new EntityNotFoundException(tenantId, "Users")))
        .map(UserDto::from)
        .index()                                       // 0-based row number, used to decide when to flush
        .concatMap(tuple -> Mono.fromRunnable(() ->
            writeUser(tuple.getT1(),tuple.getT2(),channel,buffer)))  // write the line, flush every 1,000
```

- `Flux.generate` calls its lambda once per requested element, so the cursor advances only for rows that
  were asked for. Nothing is read ahead and nothing is queued in the source.
- `Flux.usingWhen` ties the JDBC cleanup to the end of the stream, whether it completes, fails or is
  cancelled. `releaseResources()` closes the `ResultSet`, statement and connection and logs that it did.
- `limitRate(1000)` asks upstream for rows in batches of 1,000, topping up as they are consumed, instead of
  an unbounded request. This caps the rows in flight at about 1,000.
- `concatMap` handles one row at a time, so the shared write buffer is safe. The row counter is gone: the
  flush decision comes from `index()`, which is part of each element, not from a mutable `AtomicInteger`.
- `switchIfEmpty` turns a tenant with no users into an `EntityNotFoundException`; see
  [A tenant with no users](#a-tenant-with-no-users).
- `setFetchSize(app.jdbc.fetch-size)` (default 1000) asks the driver to fetch in batches. It is only a
  hint: drivers differ, and this demo uses H2.

**What it does not fix.**

- `limitRate` is not the bound by itself. It limits what is *requested*, and that matters only if the
  source honours the request; see the table below. The memory bound comes from `Flux.generate`.
- The upload step. `S3DummyStorageService.uploadFile(Path)` is called with the finished temp file. Neither
  profile deletes that file, and the recommended service carries a `FIXME` that the exported email
  addresses are PII. Backpressure here covers the database-to-file stage only.

## Try it

**The tests.** Both `UserExportRepositoryImplTest` classes run the same script against 10 stubbed rows:
request 2, then 5 more (7 in all), wait 500 ms so a producer can run ahead, then cancel. A counter ticks
once per row mapped.

```bash
./mvnw test -Dtest='UserExportRepositoryImplTest#shouldOverFetchUsers+shouldNotOverFetchUsers'
```

| Repository    | Test                      | Rows requested | Rows fetched                    |
|---------------|---------------------------|----------------|---------------------------------|
| `antipattern` | `shouldOverFetchUsers`    | 7              | 10, all of them (asserts `> 7`) |
| `recommended` | `shouldNotOverFetchUsers` | 7              | 7 (asserts `== 7`)              |

The antipattern's count is the size of the result, not what was asked for: stubbing 100,000 rows gives
100,000.

**A slow consumer.** A throwaway check outside the repository (not part of the tests) put each repository
behind `publishOn(scheduler, 1)` with a consumer that takes 50 ms per row, over 100,000 stubbed rows, and
counted after 600 ms:

| Producer                          | Rows fetched | Rows consumed |
|-----------------------------------|--------------|---------------|
| `antipattern`                     | 100,000      | 11            |
| `antipattern` + `limitRate(1000)` | 100,000      | 11            |
| `recommended`                     | 12           | 11            |
| `recommended` + `limitRate(1000)` | 1,000        | 11            |

The antipattern had read the whole result while the consumer handled 11 rows, and `limitRate` made no
difference because the source ignores it. The recommended repository stays one row ahead, or about 1,000
with `limitRate(1000)`.

**Over HTTP.** Start either profile; the request needs the `X-Tenant-ID` header like the other endpoints (`400` without
it):

```bash
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=recommended
curl -i -X POST -H 'X-Tenant-ID: 1' localhost:8080/users/export
```

```
HTTP/1.1 201 Created
Location: s3://dummy-bucket/users_<millis>.csv
Content-Type: application/json

{"fileUrl":"s3://dummy-bucket/users_<millis>.csv","checksum":"dummy-checksum"}
```

For a tenant that has users, both profiles answer the same. The upload is a stub, but the CSV is real:
`users_<millis>.csv` in `file.temp.dir` (default `java.io.tmpdir`), 137 lines for tenant 1 (a header and
136 users), each ending in CRLF as RFC 4180 asks. The only visible difference is in the log: `recommended`
prints `Within Recommended UserExportRepositoryImpl.UserCursor.releaseResources() - closing JDBC resources`
once per export.

### A tenant with no users

The profiles differ here, and it is not about backpressure:

- `recommended` fails the export with `EntityNotFoundException`, which
  `exception.handler.EntityNotFoundExceptionHandler` turns into `404 Not Found`: a problem detail titled
  `Entity Not Found`, with the detail `Users not found for tenant: <id>`.
- `antipattern` has no such check. It uploads a CSV holding only the header and answers `201 Created`.

The unit tests show each one:
`service/export/antipattern/UserExportServiceImplTest#shouldWriteOnlyHeaderWhenTenantHasNoUsers` and
`service/export/recommended/UserExportServiceImplTest#shouldFailWhenTenantHasNoUsers`. The temp file is not
cleaned up in either case.

## Where in the code

- `resource.UserExportResource` - the shared `POST /users/export`; answers `201` with a `Location` header
  and an `S3File` body.
- `repository.UserExportRepository` - the `Flux<User> findAllByTenantId(long)` contract both
  implementations share.
- `repository.antipattern.UserExportRepositoryImpl` / `repository.recommended.UserExportRepositoryImpl` -
  the two producers. The recommended one reads its fetch size from `app.jdbc.fetch-size`, selects the six
  exported columns instead of `SELECT *`, and reads a null timestamp as `null`.
- `service.antipattern.UserExportServiceImpl` / `service.recommended.UserExportServiceImpl` - write the CSV
  through a write buffer (8 MB direct buffer in the antipattern, 1 MB heap buffer in the recommended one),
  flush every 1,000 rows, then upload. A record larger than the buffer is split across flushes. The
  antipattern one also reads the tenant from a `ThreadLocal` (antipatterns 1 and 2); the recommended one
  reads it from the Reactor `Context`.
- `service.S3DummyStorageService` - the stub upload (500 ms) of the temp file's `Path`, and `dto.S3File`,
  its result.
- `helper.FileSystemHelper` and `helper.UserExportHelper` do the file and CSV work: CRLF-terminated
  records, RFC 4180 quoting, and a `'` prefix on any field that starts with `=`, `+`, `-`, `@`, tab or CR,
  so a spreadsheet does not read it as a formula (CSV injection).
- `exception.EntityNotFoundException` and `exception.handler.EntityNotFoundExceptionHandler` - the `404` for
  a tenant with no users, thrown by the recommended service only.
- `config.SchedulerConfig` - the `userExportServiceScheduler` pool both repositories and services run on.
- Tests: `repository/{antipattern,recommended}/UserExportRepositoryImplTest` (the demand tests above),
  `service/export/{antipattern,recommended}/UserExportServiceImplTest` on the shared
  `service/export/UserExportTestBase` (CSV content and escaping, flush boundaries, failures), and
  `resource/UserExportResource_IT` and `resource/UserExportResource_5xxError_IT` (both profiles over HTTP).
