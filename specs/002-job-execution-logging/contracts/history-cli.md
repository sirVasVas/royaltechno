# CLI Contract: history and operation diagnostics

## Invocation

```text
royaltechno history (--operation-id UUID | --idempotency-key UUID | --job-id ID)
                    [--since RFC3339] [--until RFC3339]
                    [--limit N] [--cursor TOKEN]
```

Рівно один selector; timestamps обов’язково містять timezone, since inclusive, until exclusive, since < until. Default — доступне 120-годинне вікно, limit=100, діапазон 1..1000. Невалідні аргументи дають один JSON error, exit 1.

operation-id читається без API key; потрібні лише дозволи OS на history file. job/idempotency selectors потребують ROYALTECHNO_API_KEY для локального scope_hash; ключ не передається мережею. Немає звернень до RoyalTechno, завантаження API policy чи створення scheduler. UUID v4 перевіряється; job ID — непорожній без control characters, до 256 символів. Невідомий selector повертає порожні events, не підтверджує існування job.

## Success, including empty history

```json
{
  "operation": "history",
  "outcome": "data",
  "data": {
    "schema_version": 1,
    "events": [],
    "next_cursor": null,
    "retention_hours": 120,
    "retention_cutoff": "2026-12-01T12:00:00Z",
    "completeness": "unknown",
    "completeness_reasons": ["no_retained_events"]
  }
}
```

Exit 0. Кожен event експортує поля DiagnosticEvent з data-model, occurred_at_us як occurred_at RFC3339 UTC; scope_hash ніколи не експортується. Nullable identifiers/details зберігаються як null. Порядок (occurred_at, event_id) ascending.

Cursor — versioned opaque token з selector fingerprint, filters, snapshot max event_id та останнім sort key; не містить секретів. Наступні сторінки використовують ті самі filters/scope; mismatch/invalid cursor → invalid_cursor, exit 1. Snapshot max event_id виключає нові inserts; видалення через retention може прибрати старі події між сторінками, тоді completeness не обіцяє повного snapshot. Expiration та cutoff переобчислюються при кожному читанні. next_cursor=null означає кінець вибірки, а не повноту всього життєвого циклу.

completeness: full/partial/unknown; allowed reasons: retention_window, time_filter, missing_start, missing_finish, logging_failure, no_retained_events, lifecycle_not_proven. Apply the exact persisted-evidence algorithm documented below and in data-model.md; no other inference of full is permitted.

## Failure

history_unavailable (I/O, permission, corruption, incompatible schema, lock timeout), invalid_arguments, invalid_cursor, missing_api_key. Один JSON {operation:history,outcome:error,error:{code,message}}, exit 1; повідомлення — safe template. Відсутній файл означає відсутню історію (empty success), а наявний, але непридатний файл — error. Cleanup failure при успішному read додає diagnostics warning, exit 0; expiry filter усе одно діє.

## Additive output for existing commands

Кожен JSON результат операції, включно з ранньою відмовою, отримує operation_id. Поточні поля operation/outcome/job/error/idempotency_key, їхня семантика й exit codes залишаються чинними. На збій logging додається:

```json
{
  "operation_id": "550e8400-e29b-41d4-a716-446655440000",
  "diagnostics": {
    "history_incomplete": true,
    "warnings": [{"code": "history_write_failed", "message": "History storage unavailable"}]
  }
}
```

Це фрагмент додаткових полів, не окремий другий JSON. За справного logging diagnostics можна опустити. Warning не замінює результат чи помилку операції й не змінює exit code; список bounded, одна причина не повторюється безмежно. Жодних текстових логів у stdout. Help зберігає чинну argparse поведінку. history не логує власне читання і не потребує operation_id нового запису історії.

## Command scope and completeness evidence

Standalone models/account commands are recorded with their own operation names and successful outcome=data; job_id/idempotency_key remain null. Never copy their response payloads into history. Help and history do not record themselves.

The authoritative algorithm is data-model.md: Persisted completeness evidence. full is possible only for an operation selector with contiguous operation_sequence=1..N and a persisted final history_incomplete=false marker. Evaluate the entire selected snapshot before pagination. Job/idempotency selectors never return full in version 1. Proven gaps or a persisted failure marker yield partial/logging_failure; missing final evidence without proven gaps yields unknown/missing_finish. A known time-filter exclusion yields partial/time_filter. Previous stdout warnings are not persisted evidence.
