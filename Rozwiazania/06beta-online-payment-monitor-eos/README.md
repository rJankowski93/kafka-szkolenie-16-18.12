# Ćwiczenie 6-beta: exactly-once (rozwiązanie)

Punkt wyjścia: rozwiązanie ćwiczenia 6. `online-payment-monitor` jest bez zmian,
zmiany są tylko w `payment-aggregator`.

## Po co

W ćwiczeniu 6 agregaty są tylko w pamięci. Transakcja Kafki obejmuje zapisy na topiki
i offsety konsumenta, ale nie mapę w pamięci, więc po restarcie sumy znikają, a offsety
są już zacommitowane. W 6-beta wynik agregacji trafia na kompaktowany topik
`payment-aggregation`, a nowe agregaty i offsety `online-payment` są zatwierdzane
w jednej transakcji (consume → transform → produce, jak test case 5).

## Co się zmieniło w payment-aggregator

| Plik | Zmiana |
|---|---|
| `Config` | konsument `online-payment` (`read_committed`, bez auto commita, bez `max.poll.records=1`, `group.instance.id`) + producent transakcyjny ze **stałym** `transactional.id` |
| `KafkaListener` | pętla: `poll` → `beginTransaction` → wysłanie nowych agregatów → `sendOffsetsToTransaction(offsety, consumer.groupMetadata())` → `commitTransaction`; przy błędzie `abortTransaction` + `seek` do początku paczki |
| `StateRestorer` | przy starcie czyta `payment-aggregation` od początku do końca (`read_committed`, `assign`, bez grupy) i odbudowuje mapę |
| `Aggregation` | niezmienny `record` (ilość trn, suma) + serializer/deserializer JSON |
| `DbInMemory` | `ConcurrentHashMap` (czyta ją też wątek HTTP); trzyma tylko stan zatwierdzony |
| `AggregationResource` | `GET /aggregations`, `GET /aggregations/{clientId}` (port 9024) |
| `pom.xml` | `spring-boot-starter-web` zamiast `spring-boot-starter` (dla endpointu) |

Pułapki, o których warto powiedzieć:
- **Mapa przy abort.** Transakcja jej nie cofnie. Zmiany idą do kopii roboczej (`changed`)
  i trafiają do `DbInMemory` dopiero po `commitTransaction()`. Bez tego wyjątek przed commitem
  daje podwójne liczenie.
- **Stały `transactional.id`.** Po restarcie `initTransactions()` z tym samym id przerywa
  niedokończoną transakcję poprzedniej instancji i odcina ją (fencing). Z `UUID.randomUUID()`
  wisząca transakcja blokowałaby LSO do `transaction.timeout.ms`.
- **`consumer.groupMetadata()`** zamiast `new ConsumerGroupMetadata(groupId)` (case 5/6):
  pełne metadane (generacja, member id) chronią przed zombie po rebalansie.
- **`group.instance.id` (static membership).** Bez tego po `kill -9` nowa instancja czeka
  ok. 45 s (`session.timeout.ms`), aż grupa wyrzuci zabitego członka. Ze stałym id wraca od razu.
- **Nowa grupa** `payment-aggregator-eos`, żeby policzyć `online-payment` od początku,
  niezależnie od offsetów z ćwiczenia 6.
- Uproszczenie: jedna instancja. Przy kilku każda potrzebuje własnego `transactional.id`
  i `group.instance.id`, a odtwarzać powinna tylko przydzielone partycje (`ConsumerRebalanceListener`).
- Wszystko to (changelog, odtwarzanie stanu, transakcje) Kafka Streams robi sam przy
  `processing.guarantee=exactly_once_v2`.

## Przygotowanie

W AKHQ utwórz topik `payment-aggregation`: 4 partycje, `cleanup.policy=compact`
(oraz `online-payment` z ćwiczenia 6, 4 partycje). Bez topiku `payment-aggregation`
serwis nie wystartuje (komunikat w logu).

## Jak sprawdzić

```bash
# płatność
curl -X POST localhost:9023/online-payment -H 'Content-Type: application/json' \
  -d '{"clientId":1,"value":250,"type":"CARD"}'

# zatwierdzone agregaty
curl localhost:9024/aggregations
```

Awarie:
- **Wyjątek przed commitem:** uruchom z `--aggregator.fail-every-n-transactions=3`
  (lub zmień w `application.yml`). Co 3. transakcja: `ABORT ... -> cofam N płatności`,
  następna próba przechodzi, sumy się zgadzają.
- **`kill -9`** w trakcie wysyłania płatności, potem ponowne uruchomienie: w logu
  `Odtworzono stan z payment-aggregation: ...`, a po chwili `COMMIT` zaległych płatności.

Co widać (sprawdzone na Kafka 4.3 / Spring Boot 4.1, 116 płatności dla 3 klientów):
- z `fail-every-n-transactions=3`: 8 abortów, wynik zgodny z wysłanymi płatnościami;
- `kill -9` w trakcie serii płatności i restart: wynik zgodny, bez strat i bez duplikatów;
- `kill -9` przy otwartej transakcji (agregat już wysłany, brak commitu): po restarcie wynik
  zgodny, a w `payment-aggregation` ten rekord widać tylko w trybie `read_uncommitted`
  (AKHQ / console consumer z `isolation.level=read_uncommitted` pokazuje o jeden rekord więcej);
- ze `group.instance.id` restart po `kill -9` przetwarza zaległe płatności po ok. 2 s,
  bez niego po ok. 45 s.
