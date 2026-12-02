# Imperative synchronization

`PUT /payments` screens a card (`isFraudulent`) and a customer (`isSanctioned`) and processes the
payment only if both checks pass. Each check is a `Mono<Boolean>`. This is antipattern 5 in the
[README](../README.md): the antipattern `resource.antipattern.PaymentResource` coordinates the two
checks with blocking, imperative primitives (a `CountDownLatch` and `AtomicReference` flags); the
fix `resource.recommended.PaymentResource` composes them with Reactor operators. A Spring profile (`antipattern` or
`recommended`) picks which one runs, as for the other pairs.

## The antipattern

Logging is omitted; the `isSanctioned` check is subscribed the same way as `isFraudulent`.

```java
final CountDownLatch latch = new CountDownLatch(2);
final AtomicReference<Boolean> isScreeningFailed = new AtomicReference<>(false);
final AtomicReference<Boolean> isAnyScreeningSkipped = new AtomicReference<>(false);

screeningService.

isFraudulent(paymentRequest.cardNumber()).

subscribe(
        isFraudulent ->{
        if(isFraudulent){
        isScreeningFailed.

set(true);
            }
                    latch.

countDown();
        },
error ->{
        isAnyScreeningSkipped.

set(true);
            latch.

countDown();
        }
                );

// ... the same for screeningService.isSanctioned(...)

                latch.

await(5,TimeUnit.SECONDS);

if(isScreeningFailed.

get() ||isAnyScreeningSkipped.

get()){
        return Mono.

error(() ->new

ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT, "Payment request screening failed"));
        }

        return paymentService.

processPayment(paymentRequest.cardNumber(),paymentRequest.

amount());
```

Both checks are subscribed by hand inside the handler, then the calling thread waits on the latch.
What each outcome of a check does:

| Outcome of a check              | Flag set                | Latch countdown               |
|---------------------------------|-------------------------|-------------------------------|
| passes (`false`)                | none                    | 1, in `onNext`                |
| positive (`true`)               | `isScreeningFailed`     | 1, in `onNext`                |
| errors                          | `isAnyScreeningSkipped` | 1, in `onError`               |
| never signals / completes empty | none                    | 0, so `await` times out at 5s |

After the wait, a set flag returns a `422`; otherwise the payment runs.

## Why it is wrong

1. **It blocks the caller's thread.** `latch.await(5, TimeUnit.SECONDS)` parks the thread that
   invoked the handler, which in WebFlux is an event-loop thread, for as long as the slower check
   takes (about 1s here, at most 5s). While it is parked, that event loop serves no other request;
   see [Try it](#try-it).
2. **It cannot short-circuit.** The wait spans both checks, so a failure is acted on only after the
   slower check has finished, and the slower check is never cancelled. With a fraud hit after 100ms
   and a sanctions check that takes 2s, the handler returns after about 2s; `Mono.when` aborts
   after 100ms and cancels the sanctions check.
3. **It fails open on silence.** `latch.await(...)` returns `false` on timeout, and the result is
   ignored. A check that never signals, or completes without a value, sets no flag and never counts
   the latch down; after 5s the handler falls through and processes the payment. Only an error or a
   positive result keeps the payment from running.
4. **It hand-rolls the bookkeeping.** Every outcome needs its own flag and its own countdown in its
   own callback, and the outcomes are then collapsed again: fraud, sanctions and a failed check all
   end as the same `422` with `"Payment request screening failed"`. The recommended version tells
   fraud and sanctions apart without a single flag.
5. **It is eager and detached.** The checks are subscribed when the method is *called*, not when the
   returned `Mono` is subscribed to (compare antipattern 3). So they never see anything written to
   the Reactor `Context` of the returned `Mono`, and a client that disconnects cannot cancel them;
   see [Try it](#try-it).
6. **It leaks a checked exception.** `throws InterruptedException` ends up in a controller
   signature only because of `latch.await(...)`.

## The fix

```java
return Mono.when(
        screeningService.isFraudulent(paymentRequest.cardNumber()),
        screeningService.

isSanctioned(paymentRequest.customerId())
        )
        .

then(
        paymentService.processPayment(paymentRequest.cardNumber(),paymentRequest.

amount())
        );
```

- Both checks run concurrently under the one subscription of the returned `Mono`. Nothing blocks, and
  nothing starts until the framework subscribes.
- The first failure aborts the request and cancels the other check. The recommended
  `PaymentScreeningServiceImpl` signals a denial as an error (`FraudulentCardException`,
  `SanctionedCustomerException`) instead of a `true` value, so no flags are needed.
- `exception.handler.PaymentExceptionHandler` maps each of those exceptions to a `422` problem
  detail with its own title.
- `paymentService.processPayment(...)` is built eagerly but is lazy, so it runs only after both
  checks have completed.

This version has no timeout, so a check that never signals would hang the request. Adding
`.timeout(...)` to the returned `Mono` is the declarative counterpart of `latch.await(5, ...)`, and it
fails closed: a `TimeoutException`, both checks cancelled, and the payment not run, instead of the
payment going ahead.

## Try it

Start either profile; requests need the `X-Tenant-ID` header like the other endpoints:

```bash
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=antipattern
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=recommended
```

The screening services are stubs: each call takes 1s (`Mono.delay`), an even card number counts as
fraudulent and a customer id starting with `bot` counts as sanctioned.

```bash
curl -s -X PUT -H 'X-Tenant-ID: 1' -H 'Content-Type: application/json' \
  -d '{"cardNumber":2,"amount":100,"customerId":"alice","requestId":"r1"}' localhost:8080/payments
```

| Request                           | `antipattern`                                     | `recommended`                               |
|-----------------------------------|---------------------------------------------------|---------------------------------------------|
| odd card number, customer `alice` | `200`, `SUCCESS`, after about 2s                  | `200`, `SUCCESS`, after about 2s            |
| even card number (`2`)            | `422`, message `Payment request screening failed` | `422`, title `Fraudulent Card Detected`     |
| customer `bot-1`, odd card number | `422`, message `Payment request screening failed` | `422`, title `Sanctioned Customer Detected` |

**A client that goes away.** Disconnect after half a second (`curl --max-time 0.5 ...`, odd card
number `7`, customer `carol`) and watch the application log. Under `antipattern`, both
`Checking if card number 7 is fraudulent` and `Checking if customer carol is sanctioned` are still
logged about a second after the request arrived; under `recommended`, neither is, because the
disconnect cancelled both checks.

**A blocked event loop.** Reactor Netty normally runs several event loops, so one blocked handler
is easy to miss. Start the app with a single one and send three requests at once:

```bash
./mvnw clean spring-boot:run -Dspring-boot.run.profiles=antipattern \
  -Dspring-boot.run.jvmArguments=-Dreactor.netty.ioWorkerCount=1
```

```bash
for n in 1 2 3; do
  curl -s -o /dev/null -w "request $n: %{http_code} %{time_total}s\n" -X PUT \
    -H 'X-Tenant-ID: 1' -H 'Content-Type: application/json' \
    -d '{"cardNumber":3,"amount":100,"customerId":"alice","requestId":"c'$n'"}' localhost:8080/payments &
done; wait
```

Each request needs about 2s on its own. Under `antipattern` the handlers queue behind each other on
the one blocked event loop: expect roughly 3s, 3s and 4s. Repeat with the `recommended` profile and
all three take about 2s.

## Where in the code

- `resource.antipattern.PaymentResource` / `resource.recommended.PaymentResource` - the two
  `/payments` controllers.
- `service.antipattern.PaymentScreeningServiceImpl` - the stub checks; a positive result is a `true`
  value.
- `service.recommended.PaymentScreeningServiceImpl` - the stub checks; a positive result throws
  `FraudulentCardException` or `SanctionedCustomerException`.
- `exception.handler.PaymentExceptionHandler` - maps those two exceptions to `422`.
- `service.PaymentScreeningService` - the `Mono<Boolean>` contract both implement.
- `service.PaymentService` - simulates the payment (1s). `dto.PaymentRequest` and `dto.PaymentResult`
  are the request and response bodies.
