# Data Model: Job Execution History

## History store

Окремий `history.sqlite3`; каталог 0700, файл і journal 0600, без послаблення чинних дозволів. Не слідувати symlink до небезпечного розташування; permission/schema/corruption failures — diagnostics, без видалення чи пересоздання чинного файлу. Немає FK до робочого стану. Версія схеми — PRAGMA user_version, початково 1; невідома новіша схема дає history_unavailable.

## DiagnosticEvent

| Field | Type / invariant |
|---|---|
| event_id | SQLite INTEGER PRIMARY KEY AUTOINCREMENT; ніколи не перевикористовується |
| schema_version | integer, 1 |
| occurred_at_us | integer, UTC epoch microseconds; час виникнення |
| operation_id | UUID v4, обов’язковий |
| operation | submit/status/wait/cancel/reconcile/models/account/unknown; можливі ранні CLI failures |
| scope_hash | nullable, внутрішній hash ключа; не експортується |
| idempotency_key | nullable, лише валідований і прив’язаний до scope ключ |
| job_id | nullable, перевірений ідентифікатор, прив’язаний до scope |
| level | info/warning/error |
| event_type | operation_started, validation_result, submission_bound, dispatch_attempt, request_result, deferred, resumed, retry_scheduled, job_observed, operation_finished |
| stage | arguments/configuration/input/admission/dispatch/poll/cancel/reconcile/state/complete |
| outcome | data/started/accepted/queued/processing/succeeded/failed/canceled/deferred/unchanged/ambiguous/wait_timeout/error/reconciled |
| operation_sequence | positive integer; assigned before every intended write, including failed writes; unique and increasing within operation_id |
| request_sequence | nullable positive integer; логічне звернення в межах операції |
| attempt | nullable positive integer; реальна транспортна спроба всередині request_sequence |
| details | JSON з allowlist, finite scalar values, без довільних вкладених payload |

Details: source (local/upstream/transport), code (known enum або unknown), message (локальний безпечний шаблон), http_status, retry_decision (retry/stop/wait/unknown), delay_sec, resume_at (nullable UTC), resume_condition (known enum), limit_name, limit_value, observed_value, duration_ms. Невідомі значення — null, не вигаданий нуль. Запис details має верхню межу 8 KiB; перевищення не повинно тихо обрізати суттєві поля: safe fallback event і warning history_incomplete.

Індекси: (operation_id, occurred_at_us, event_id), (scope_hash, idempotency_key, occurred_at_us, event_id), (scope_hash, job_id, occurred_at_us, event_id), occurred_at_us.

## CorrelationLink

Зв’язок operation_id із scope_hash, idempotency_key та job_id; ключ — унікальна комбінація ненульових identifiers, updated_at_us для retention. Виникає лише після підтвердження належності в JobService/StateStore. При появі job_id пошук включає ранні події за тим самим scope+idempotency_key. Операція з відхиленим чужим або повторно використаним ключем не прив’язується до чужої історії. Події одного operation selector ніколи не розширюються до інших operations.

Links — похідна діагностика, не підстава дозволяти подання. Link зберігається, доки на нього посилаються непрострочені події; після цього видаляється. Наявний StateStore можна читати для перевіреної прив’язки нового спостереження, але history не звертається до нього для виконання пошуку.

## Operation context (in memory)

UUID, operation, поточні перевірені identifiers, request sequence та attempt counters, monotonic start, bounded список warnings. Diagnostics history_incomplete вмикається після write/cleanup failure; причина — safe category, не raw exception. Під час збою збереження відсутні події не синтезуються заднім числом.

## Lifecycle and completeness

operation_started → validation_result → нуль або більше dispatch/deferred/retry/job_observed → operation_finished. Завдання і операція мають різні outcomes: accepted submission чи wait_timeout не означають succeeded/failed job. Кожне повторне опитування може дати job_observed unchanged; не видавати його за перехід стану. Справжній job outcome береться лише з підтвердженої відповіді.

Completeness and retention behavior are defined by the exact algorithm in Persisted completeness evidence below. Expired events are excluded from reads; no private-identifier tombstones remain after cleanup, so never-existing and fully expired history cannot be distinguished.

### Persisted completeness evidence

DiagnosticEvent.details additionally permits history_incomplete (boolean on operation_finished) and logging_failure_code (nullable safe enum: write_failed/cleanup_failed/sanitization_failed). DiagnosticEvent.operation_sequence is assigned before writing each intended event, including operation_started and operation_finished. The final sequence N is the expected number of intended events. Operation context keeps a sticky history_incomplete flag: once set it never resets during that operation. Even if ordinary writing is disabled after a failure, allow one best-effort final event write with the sticky flag, without retries. Failed final persistence still produces the current JSON warning.

Compute completeness across the selected snapshot before pagination. For an operation selector, full requires operation_started at sequence 1, operation_finished at sequence N with history_incomplete=false, every unique sequence 1..N present, and no events excluded by time filters or retention. A proven sequence gap or persisted history_incomplete=true gives partial/logging_failure. Known exclusions give partial/time_filter or partial/retention_window. Without a proven gap, missing boundaries give unknown/missing_start or unknown/missing_finish; they do not prove a job failure. Empty results give unknown/no_retained_events. Known partial takes precedence over unknown; accumulate all supported reasons.

For job/idempotency selectors, never return full in schema version 1: complete lifetime coverage is not provable. Return partial for known gaps, otherwise unknown/lifecycle_not_proven. Never reconstruct logging_failure from a previous process stdout; without persisted evidence use unknown. No private identifier tombstones are required.
