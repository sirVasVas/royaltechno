# Tasks: Історія виконання завдань і діагностичне логування

**Input**: design documents from `specs/002-job-execution-logging/`.
**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md), [data-model.md](data-model.md), [CLI contract](contracts/history-cli.md), [quickstart.md](quickstart.md).
**Tests**: автоматизоване покриття обов’язкове за constitution III та plan. У кожній фазі спочатку написати відповідні тести й переконатися, що вони виявляють відсутню поведінку, потім реалізувати й виконати їх повторно. Жодних платних live jobs.
**Organization**: три історії з spec; US1 P1, US2 P1, US3 P2.

## Format: `[ID] [P?] [Story] Description`

Кожне завдання має checkbox, послідовний ID та шлях. [P] означає незалежні файли в межах зазначеної хвилі після спільних prerequisites; це можливість паралельної роботи, а не вимога запускати агентів.

## Path Conventions

Шляхи `src/`, `tests/`, `README.md` відносні до кореня репозиторію. Посилання на модель відносні до цього каталогу. `data-model.md: Entity.field` — явна цитата канонічного визначення поля; обмеження не дублюються в завданнях.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: підготувати ізольовану перевірку без зміни runtime dependencies.

- [X] T001 Підготувати fixture helpers для тимчасового state directory, керованого UTC/monotonic clock і заборони live HTTP у tests/conftest.py; зберегти чинні fixtures і не змінювати pyproject.toml без потреби.
- [X] T002 Підготувати factories типізованих подій, локальних scoped identifiers і scripted mocked lifecycle у tests/integration/conftest.py для сценаріїв specs/002-job-execution-logging/quickstart.md.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: безпечне сховище й recorder, спільні для всіх історій. Залежить від T001–T002.

- [X] T003 [P] Написати unit checks commit durability, стабільного порядку, schema/version rejection, permissions і non-destructive corruption handling у tests/unit/test_history_store.py згідно з data-model.md: History store та DiagnosticEvent.
- [X] T004 [P] Написати unit checks allowlist, finite values, safe unknown errors, bounded warnings і fallback oversized details у tests/unit/test_diagnostics.py; заборонити raw argv/payload/exception text за research.md.
- [X] T005 Створити схему, індекси й insert/read primitives у src/royaltechno/history.py: реалізувати канонічні поля data-model.md: DiagnosticEvent.event_id, DiagnosticEvent.schema_version, DiagnosticEvent.occurred_at_us, DiagnosticEvent.operation_id, DiagnosticEvent.operation, DiagnosticEvent.scope_hash, DiagnosticEvent.idempotency_key, DiagnosticEvent.job_id, DiagnosticEvent.level, DiagnosticEvent.event_type, DiagnosticEvent.stage, DiagnosticEvent.outcome, DiagnosticEvent.request_sequence, DiagnosticEvent.attempt, DiagnosticEvent.details; schema user_version та storage правила — data-model.md: History store. Залежить від T003–T004. Also implement data-model.md: DiagnosticEvent.operation_sequence and the final marker constraints of DiagnosticEvent.details from Persisted completeness evidence.
- [X] T006 Реалізувати безпечне відкриття окремого history.sqlite3 через наявний state_directory(), permissions/journal, захист symlink, commit acknowledgement і bounded busy wait без retries у src/royaltechno/history.py; не використовувати operational transactions і не пересоздавати пошкоджений файл. Залежить від T005.
- [X] T007 Реалізувати OperationContext, типізований sanitizer, non-throwing recorder і no-op adapter у src/royaltechno/diagnostics.py за data-model.md: Operation context (in memory) та DiagnosticEvent.details; enum validation для DiagnosticEvent.operation, DiagnosticEvent.level, DiagnosticEvent.event_type, DiagnosticEvent.stage, DiagnosticEvent.outcome; bounded thread-safe warning aggregation і fallback event при переповненні details. Залежить від T006. Assign data-model.md: DiagnosticEvent.operation_sequence before intended writes; keep sticky final DiagnosticEvent.details (history_incomplete) and safe logging_failure_code as defined under DiagnosticEvent.details in Persisted completeness evidence; permit one final best-effort write after degradation.

**Checkpoint**: unit checks T003–T004 проходять; збої recorder не виходять до бізнес-логіки. Жодна user story не починається до T007.

## Phase 3: User Story 1 — Відстежити виконання запису (Priority: P1) — MVP

**Goal**: збережена пов’язана історія виконання між запусками; коректний operation_id у результаті.
**Independent Test**: mocked submit → queued → processing → succeeded для двох записів, status в іншому процесі; через store read перевірити ізоляцію й повну хронологію без залежності від майбутньої CLI-команди US3.

### Tests for User Story 1

- [X] T008 [P] [US1] Написати контрактні перевірки additive operation_id, одного JSON, збереження outcome/exit codes та ранніх argument/policy/input/missing-key failures у tests/contract/test_operation_diagnostics.py за contracts/history-cli.md: Additive output for existing commands. Cover standalone models/account operation names, outcome=data, null job identifiers and absence of response payload in events.
- [X] T009 [P] [US1] Написати lifecycle/cross-process checks, зв’язування pre-job подій, однакового timestamp order, repeated submit, rejected foreign key та missing_finish у tests/integration/test_history_lifecycle.py за quickstart.md §§1,5.

### Implementation for User Story 1

- [X] T010 [US1] Реалізувати persisted correlation links і scoped selector read у src/royaltechno/history.py з канонічними визначеннями data-model.md: CorrelationLink.operation_id, CorrelationLink.scope_hash, CorrelationLink.idempotency_key, CorrelationLink.job_id, CorrelationLink.updated_at_us та унікальністю з секції CorrelationLink; operation selector не розширює вибірку до інших операцій. Залежить від T008–T009.
- [X] T011 [US1] Створювати контекст перед validation і передавати його через єдине завершення результату в src/royaltechno/cli.py; завершальний event і close diagnostics отримати перед єдиним emit, help не записувати; повернути operation_id навіть за ранньої відмови. Залежить від T010.
- [X] T012 [US1] Додати optional recorder у JobService і факти validation, binding, admission, accepted/ambiguous submission та спостережуваних job states у src/royaltechno/job_service.py; ownership перевіряти до links, idempotency генерацію не змінювати. Залежить від T011. Record standalone models/account start/result/finish without copying response payload.
- [X] T013 [US1] Додати optional recorder, request sequence та фактичні dispatch/result події у src/royaltechno/scheduler.py за data-model.md: DiagnosticEvent.request_sequence та DiagnosticEvent.attempt; не копіювати raw transport дані й не дублювати POST accounting. Залежить від T012.
- [X] T014 [US1] Завершити події wait/cancel/reconcile і cached/304/unchanged observation у src/royaltechno/job_service.py; вкладений status і рекурсія PollNotDue використовують один context та одну top-level operation_finished; відрізняти operation outcome від confirmed job outcome. Залежить від T013.
- [X] T015 [US1] Запустити й довести T008–T009 до проходження, перевірити незмінність HTTP call counts та чинних lifecycle contracts; зафіксувати відтворювані команди/результати в specs/002-job-execution-logging/quickstart.md. Залежить від T014.

**Checkpoint**: US1 можна продемонструвати через persisted store та JSON результат без US2/US3. Це MVP для перевірки історії; повна вимога п’ятиденного retention завершується в US3.

## Phase 4: User Story 2 — Причини відкладення та помилки (Priority: P1)

**Goal**: пояснення конкретного рішення й безпечна діагностика, продовження операцій при несправності history.
**Independent Test**: fixtures capacity/rate/poll/retry/invalid input/timeout/ambiguous submission; встановити stage/source/reason/next action з історії за п’ять хвилин. Порівняти результати й кількість звернень зі справним та несправним recorder.

### Tests for User Story 2

- [X] T016 [P] [US2] Написати failure injection tests для permission, full disk, busy, corruption і final-event failures у tests/integration/test_history_failures.py; перевірити всі submit/status/wait/cancel/reconcile результати та warning при logging failure за quickstart.md §4. Cleanup-specific integration belongs to T024/T030 after T027; this task tests writer and final-event failures only.
- [X] T017 [P] [US2] Написати таблицю сценаріїв capacity/queue_full/rate/poll pause, GET/POST retry, local/upstream/transport error, timeout і unknown cause у tests/integration/test_history_decisions.py за spec.md: User Story 2 та quickstart.md §2.

### Implementation for User Story 2

- [X] T018 [US2] Додати scheduler events початку/зміни очікування, resumed, retry scheduling і stop decisions у src/royaltechno/scheduler.py; конкретні allowlisted delay/limits/condition/source з data-model.md: DiagnosticEvent.details, без подій на кожній короткій ітерації; не змінювати timing policy. Залежить від T016–T017.
- [X] T019 [US2] Додати business diagnostics до capacity/live-data deferral, POST retry і ambiguity/reconciliation paths у src/royaltechno/job_service.py за data-model.md: DiagnosticEvent.details; unavailable reason/time позначати unknown/null, не вигадувати причину чи повтор. Залежить від T018.
- [X] T020 [US2] Завершити safe exception classification і suppression writer failure у src/royaltechno/diagnostics.py; виключити payload, URL, prompt, confirmation-ref, authorization та nested raw messages; degraded recorder продовжує видавати operation context. Залежить від T019.
- [X] T021 [US2] Інтегрувати bounded diagnostics warnings в усі JSON exit paths у src/royaltechno/cli.py за contracts/history-cli.md; logging failure не змінює outcome/exit code, фінальна невдала подія видима до emit. Залежить від T020.
- [X] T022 [US2] Запустити T016–T017 і sanitizer tests, довести до проходження; перевірити п’ятихвилинний діагностичний сценарій і записати evidence у specs/002-job-execution-logging/quickstart.md. Залежить від T021. This checkpoint excludes cleanup integration, which is validated in T030.

**Checkpoint**: усі причини US2 відтворювані, збій історії не спричиняє повторного платного подання.

## Phase 5: User Story 3 — Аналіз за останні п’ять днів (Priority: P2)

**Goal**: окрема local-only JSON CLI-команда з фільтрами й pagination; точне 120-годинне зберігання та очищення.
**Independent Test**: seed history без сервісу генерації; читання всіма selectors, pagination і timestamps; керований час на межі 120 годин, startup після бездіяльності та maintenance без нових подій.

### Tests for User Story 3

- [X] T023 [P] [US3] Написати повний CLI contract test у tests/contract/test_history_cli.py: selector validation, scope/key requirements, timezone/range/limit, cursor mismatch, empty/error, permissions, no-network/no-policy/no-StateStore та completeness за contracts/history-cli.md. Test persisted completeness across restarts: contiguous sequence and final marker, intermediate gap, missing final marker, time-filter exclusions, pagination independence and job lifecycle_not_proven.
- [X] T024 [P] [US3] Написати retention boundary/links tests у tests/unit/test_history_retention.py для quickstart.md §3; окремо перевірити hourly timer без нових подій та попередження cleanup failure. Include business-operation continuity, unchanged HTTP counts and JSON warnings for startup/hourly cleanup faults; these integration checks run in T030 after T027.

### Implementation for User Story 3

- [X] T025 [US3] Реалізувати filtered query, scoped lookup, keyset pagination і cursor validation у src/royaltechno/history.py за contracts/history-cli.md; timestamp projection та порядок — data-model.md: DiagnosticEvent.occurred_at_us, DiagnosticEvent.event_id, scope не експортувати за DiagnosticEvent.scope_hash. Залежить від T023–T024.
- [X] T026 [US3] Додати retention cutoff до кожного read та транзакційне очищення лише expired events і orphan links у src/royaltechno/history.py за data-model.md: CorrelationLink.updated_at_us та Lifecycle and completeness; state.sqlite3, job state і idempotency state не змінювати. Залежить від T025.
- [X] T027 [US3] Додати startup cleanup та погодинний maintenance з окремими thread-owned connections, bounded завершенням і thread-safe warnings у src/royaltechno/diagnostics.py; timer незалежний від надходження подій і не затримує вихід процесу. Залежить від T026.
- [X] T028 [US3] Додати parser/routing history перед API initialization у src/royaltechno/cli.py; реалізувати всі аргументи та JSON/error/exit semantics за contracts/history-cli.md, без self-logging, live HTTP, scheduler, StateStore чи policy. Залежить від T027.
- [X] T029 [US3] Реалізувати completeness full/partial/unknown та reasons без припущень про відсутні події у src/royaltechno/history.py; орієнтуватися на data-model.md: Lifecycle and completeness та contracts/history-cli.md, не вважати next_cursor=null доказом повноти. Залежить від T028. Implement the exact algorithm in data-model.md: Persisted completeness evidence using DiagnosticEvent.operation_sequence and DiagnosticEvent.details; unknown when prior logging loss cannot be proved, full only for operation selectors.
- [X] T030 [US3] Запустити T023–T024, перевірити cutoff між cursor pages, відсутній проти пошкодженого store й незмінність робочих таблиць; записати команди/результати в specs/002-job-execution-logging/quickstart.md. Залежить від T029. Run cleanup fault integration after T027; verify persisted completeness after restarting the reader process.

**Checkpoint**: history придатна для оператора, всі події молодші 120 годин збережені, expired очищуються за графіком.

## Phase 6: Polish & Cross-Cutting Concerns

- [X] T031 [P] Додати й виконати multiprocess checks для 20 записів, concurrent write/read/cleanup, rejected foreign link і crash after commit у tests/integration/test_history_processes.py за quickstart.md §5; справний store не втрачає подій, fault scenarios дають явну неповноту.
- [X] T032 [P] Додати й виконати end-to-end privacy checks database/journal/history output/warnings з контрольними секретами та unsafe paths у tests/integration/test_history_privacy.py за quickstart.md §6; повторити null/finite/enum/oversize sanitizer coverage з tests/unit/test_diagnostics.py.
- [X] T033 [P] Оновити README.md: history examples, selectors, scope/key rules, retention, warnings, pagination, місце сховища та межі повноти; послатися на specs/002-job-execution-logging/contracts/history-cli.md.
- [X] T034 Виконати ruff check ., ruff format --check ., pytest і всі сценарії specs/002-job-execution-logging/quickstart.md; усунути регресії, внести фактичні результати й обмеження в цей quickstart.md. Залежить від T031–T033 та всіх story checkpoints.

## Dependencies & Execution Order

### Phase Dependencies

```text
T001 → T002 → (T003 || T004) → T005 → T006 → T007
    → US1: (T008 || T009) → T010 → T011 → T012 → T013 → T014 → T015
    → US2: (T016 || T017) → T018 → T019 → T020 → T021 → T022
    → US3: (T023 || T024) → T025 → T026 → T027 → T028 → T029 → T030
    → (T031 || T032 || T033) → T034
```

### User Story Dependencies

US1 починається після foundation; US2 розширює події US1; US3 використовує store/context і додає операторський доступ та retention. Це свідомо послідовні delivery increments через спільні runtime-файли. Незалежні критерії кожної історії перевіряються її fixtures, без необхідності запускати інші користувацькі сценарії. US3 query можна перевірити на seed events без live lifecycle.

### Within Each User Story

Спочатку незалежні тести, потім реалізація в порядку залежностей, потім запуск тестів і перевірка checkpoint. Зміни одного src файлу між фазами виконуються послідовно. [P] не застосовується до runtime tasks зі спільними файлами.

### Parallel Opportunities

T003/T004 — окремі unit modules; T008/T009, T016/T017, T023/T024 — незалежні тестові файли відповідної story після prerequisites; T031/T032/T033 — окремі test/docs files після всіх історій. Для кожної пари prerequisite вже завершено, залежності всередині пари відсутні.

## Parallel Example: User Story 1

Після T007 одночасно підготувати T008 у tests/contract/test_operation_diagnostics.py і T009 у tests/integration/test_history_lifecycle.py; потім послідовно T010–T015.

## Parallel Example: User Story 2

Після T015 одночасно підготувати T016 у tests/integration/test_history_failures.py і T017 у tests/integration/test_history_decisions.py; потім послідовно T018–T022.

## Parallel Example: User Story 3

Після T022 одночасно підготувати T023 у tests/contract/test_history_cli.py і T024 у tests/unit/test_history_retention.py; потім послідовно T025–T030.

## Implementation Strategy

### MVP First (User Story 1 Only)

T001–T015 дають технічний MVP: durable correlated lifecycle, operation_id, безпечний recorder та перевірені cross-process зв’язки. Для демонстрації використовується store reader і fixtures. Операторський CLI та повне retention входять до US3, тому MVP не означає виконання всього запиту.

### Incremental Delivery

US1 → історія; US2 → діагностика причин і явно погоджене продовження при logging failure; US3 → доступний оператору аналіз та п’ятиденний retention; polish → concurrency/privacy і повна регресія. Після кожного checkpoint оновлювати статус задач тільки за фактичного завершення.

## Requirement Coverage

| Requirements | Implementing tasks | Validation |
|---|---|---|
| FR-001–004 | T005–T014 | T008–T009, T015 |
| FR-005–006 | T018–T020 | T017, T022 |
| FR-007 | T025, T028–T029 | T023, T030 |
| FR-008–009 | T026–T027 | T024, T030–T031 |
| FR-010 | T006–T007, T020 | T004, T032 |
| FR-011 | T011, T021, T028 | T008, T023, T034 |
| FR-012 | T007, T020–T021, T027 | T016, T022 |
| SC-001–005 | усі story increments | T015, T022, T030–T034 |

## Notes

Нових runtime dependencies не потрібно. Не змінювати зовнішній RoyalTechno API, API policy, поточні retries чи idempotency rules. Не створювати tasks для live billable generation. Усі посилання на constraints — канонічна модель; її зміни потребують узгодження design artifacts.

## Phase 7: Convergence

Present-state assessment: 199 pytest checks and Ruff passed; the following verified gaps remain. Complete these corrective tasks without changing the prior task history.

- [X] T035 F1 [HIGH]: Restore the planned 50 ms maximum SQLite busy timeout in src/royaltechno/history.py and remove the automatic retry of a failed final-event insert in src/royaltechno/diagnostics.py. One final best-effort attempt after earlier degradation remains allowed, but do not retry that final attempt. Add lock-contention and insert-call-count regression checks in tests/unit/test_history_store.py and tests/unit/test_diagnostics.py; retain visible warnings and unchanged business results per plan: Performance Goals, T006, T007, FR-012 (contradicts)
- [X] T036 F2 [HIGH]: Map successful CLI job_state results to the confirmed observed state when finishing diagnostics in src/royaltechno/cli.py and src/royaltechno/diagnostics.py; do not normalize a successful status/wait/cancel observation into error. Preserve original CLI outcome/exit code and the distinction between operation completion and terminal job success. Cover queued/processing/succeeded/failed/canceled observations and wait_timeout in tests/contract/test_operation_diagnostics.py and tests/integration/test_history_lifecycle.py per FR-004, US1/AC1, T014 (contradicts)
- [X] T037 F3 [HIGH]: Instrument actual POST retry scheduling, delay and subsequent attempt identity in src/royaltechno/job_service.py, and include available limiting values/bounds in capacity/rate/poll deferrals from src/royaltechno/job_service.py and src/royaltechno/scheduler.py. Record safe source/stage/retry decisions without changing limits, sleeps or submission behavior. Replace sanitizer-only evidence with real mocked service/scheduler assertions in tests/integration/test_history_decisions.py per FR-005, FR-006, US2/AC1, US2/AC2, T018, T019 (partial)
- [X] T038 F4 [HIGH]: Correct completeness calculation in src/royaltechno/history.py for operation/job/idempotency selectors: persisted history_incomplete markers must yield partial/logging_failure even with contiguous sequences; distinguish retention/filter exclusions from proven write gaps; detect required start/final markers; return unknown/no_retained_events for an empty selected snapshot. Keep job lifetime completeness conservative and compute over the snapshot before pagination. Add cross-process, filtered-empty and retention-boundary regression tests in tests/contract/test_history_cli.py and tests/unit/test_history_retention.py per FR-007, T029, plan: persisted completeness evidence (contradicts)
- [X] T039 F7 [HIGH]: Preserve scoped correlation of failed status/wait/cancel observations for jobs not already linked in history in src/royaltechno/cli.py and src/royaltechno/job_service.py. Validate the requested job identifier, attach it as observation context without claiming successful ownership or a job state, and never attach unverified submission keys or foreign histories. Add mocked job-not-found/transport-failure cases with an initially empty history and assert discoverability through job and operation selectors in tests/integration/test_history_lifecycle.py per FR-003, US1/AC3, T010, T014 (partial)
- [X] T040 F5 [MEDIUM]: Replace full-result fetchall plus Python slicing in src/royaltechno/history.py with bounded keyset page retrieval and streaming or aggregate completeness evaluation over one consistent snapshot; preserve stable cursors and correct time-filter/retention semantics. Add a large retained-history regression proving bounded page materialization in tests/unit/test_history_store.py and pagination checks in tests/contract/test_history_cli.py per plan: Performance Goals, T025 (partial)
- [X] T041 F6 [MEDIUM]: Enforce RFC3339 timestamp grammar and validate cursor structure/filter binding before the absent-store shortcut in src/royaltechno/history.py and src/royaltechno/cli.py. Normalize accepted UUID selector spellings for lookup so equivalent UUID forms do not silently miss history. Add valid-offset, non-RFC3339, absent-store invalid-cursor and equivalent-UUID regression cases in tests/contract/test_history_cli.py per T023, T028, plan: history CLI contract (partial)

## Phase 8: Convergence

Present-state verification: 225 tests passed and one 20-process history test failed; Ruff and formatting checks passed. Remaining verified gaps follow.

- [X] T042 F8 [HIGH]: Resolve dropped committed lifecycle events under the supported 20-process workload in src/royaltechno/history.py and src/royaltechno/diagnostics.py, including concurrent cleanup/read/initialization. The current full-suite run fails tests/integration/test_history_processes.py::test_twenty_processes_commit_isolated_operation_histories because operation_finished is missing. Identify and remove contention amplification or resource-lifecycle causes while preserving the 50 ms busy-wait bound, no insert retries, explicit degraded-history warnings and unchanged business behavior. Strengthen process tests to collect worker diagnostics and verify all expected events under the supported normal workload; rerun the failing scenario and the full suite, documenting evidence in specs/002-job-execution-logging/quickstart.md. Do not mask the loss by weakening the success assertion per SC-004, FR-009, T031, T035 (partial)
- [X] T043 F9 [HIGH]: Require an explicit boolean false final history_incomplete marker before returning full in src/royaltechno/history.py::_completeness_aggregate. Current aggregation treats an absent marker as proof of completeness. Validate that the qualifying final event is the sequence-N event; missing, null or invalid markers must yield unknown rather than full, while true still yields partial/logging_failure. Add persisted-event regression cases in tests/unit/test_history_store.py and tests/contract/test_history_cli.py, including a final event whose details omit the marker, per FR-007, T029, T038, plan: persisted completeness evidence (contradicts)
- [X] T044 F10 [HIGH]: Persist the POST retry/backoff decision, safe error reason, attempt identity and planned delay in src/royaltechno/job_service.py before time.sleep or live-limit revalidation. The current retry_scheduled event is emitted only after both complete, losing the explanation if the process stops during sleep or revalidation prevents the next POST. Distinguish the scheduling decision from an actual later dispatch; do not claim a future request occurred or change idempotency/retry timing. Add tests/integration/test_history_decisions.py assertions that inspect stored history from the sleep hook and cover revalidation failure and capacity loss after waiting, per FR-005, FR-006, US2/AC2, T019, T037 (partial)

## Phase 9: Convergence

Present-state verification: 234 tests passed; Ruff and formatting checks passed. One initialization-blocking gap remains.

- [X] T045 F11 [HIGH]: Replace unbounded initialization flock(LOCK_EX) waiting in src/royaltechno/history.py with bounded acquisition of the private initialization lock. A process holding history.sqlite3.init.lock currently stalls every new HistoryStore indefinitely before any warning can be emitted. Preserve schema serialization, the existing 50 ms SQLite busy bound, no insert retries and the separate working-state store. On initialization lock contention past the bounded acquisition budget, surface a safe HistoryError so src/royaltechno/cli.py::_new_recorder continues the business operation with history_incomplete diagnostics; history reads must return the documented storage error rather than hang. Add a separate-process held-lock test in tests/unit/test_history_store.py and a mocked-success CLI continuity test in tests/integration/test_history_failures.py. Keep the 20-process normal-workload test passing without dropping events or weakening assertions, and rerun the full suite per FR-012, plan: bounded logging and failure isolation, T006, T042 (contradicts)
