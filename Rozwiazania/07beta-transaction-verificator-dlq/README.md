# Ćwiczenie 7-beta: DLQ (rozwiązanie)

Punkt wyjścia: rozwiązanie ćwiczenia 7. `credit-card-monitor` i `online-payment-monitor` są bez zmian,
zmiany są tylko w `transaction-verificator`.

## Co się zmieniło w transaction-verificator

| Plik | Zmiana |
|---|---|
| `TrnVerificatorService` | transakcja > 50 000 → `TrnLimitExceededException` |
| `TrnLimitExceededException` | nowy wyjątek |
| `KafkaConsumerConfig` | `ErrorHandlingDeserializer` (delegate: `JacksonJsonDeserializer`), `factory.setCommonErrorHandler(...)`, filtr odporny na `null` |
| `KafkaDltConfig` | `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` (2 ponowienia co 1 s), fabryka dla listenera DLT |
| `DltListener` | czyta oba topiki `-dlt` i wypisuje przyczynę błędu z nagłówków `KafkaHeaders.DLT_*` |

Pułapki, o których warto powiedzieć:
- Projekt ma **własną** fabrykę listenerów i **nie ma** auto-konfiguracji Kafki ze Spring Boot
  (jest tylko `spring-kafka`), więc error handler trzeba podpiąć ręcznie.
- Topiki DLT tworzymy **ręcznie w AKHQ przed uruchomieniem** serwisu: `credit-card-trn-dlt`
  i `online-payment-dlt`, po 4 partycje (≥ tyle co źródłowe, bo recoverer pisze na tę samą partycję).
  Jeśli serwis wystartuje wcześniej, broker sam utworzy je z 1 partycją i wysyłka na partycję 1-3
  się nie uda — wtedy usuń topiki, utwórz je ponownie z 4 partycjami i zrestartuj serwis.
- Na DLT trafiają dwa rodzaje wartości: obiekt `SimpleTrn` (błąd w logice) i surowe bajty
  (zepsuty JSON). Stąd dwa szablony w recovererze (`byte[]` → `ByteArraySerializer`, reszta → JSON).

## Jak sprawdzić

```bash
# limit przekroczony → 3 próby w logach, potem credit-card-trn-dlt
curl -X POST localhost:9021/credit-card-trn -H 'Content-Type: application/json' \
  -d '{"clientId":2,"value":60000,"city":"Kraków","companyName":"Sklep"}'

# poprawna transakcja → trn-to-verification
curl -X POST localhost:9021/credit-card-trn -H 'Content-Type: application/json' \
  -d '{"clientId":1,"value":500,"city":"Kraków","companyName":"Sklep"}'
```

Zepsuty JSON: w AKHQ wyślij na `credit-card-trn` wartość `abc`.

Co widać (sprawdzone na Kafka 4.3 / Spring Boot 4.1):
- **bez** `ErrorHandlingDeserializer`: nieskończona pętla `Consumer exception ... This error handler
  cannot process 'SerializationException's directly`. Partycja stoi, a logi rosną o setki tysięcy
  linii na kilka sekund.
- **z** `ErrorHandlingDeserializer`: rekord od razu (bez ponowień) ląduje na `credit-card-trn-dlt`,
  a `DltListener` wypisuje `DeserializationException: failed to deserialize`.
