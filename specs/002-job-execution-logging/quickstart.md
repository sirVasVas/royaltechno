# Quickstart validation: Job execution history

Це сценарії реалізованої історії виконання. Інтеграційні API перевірки використовують mock transport; жодне платне завдання не надсилається.

## Setup

У корені репозиторію, Python 3.13+ та наявне development environment:

```bash
source .venv/bin/activate
python -m pip install -e '.[dev]'
export ROYALTECHNO_STATE_DIR="$(mktemp -d)"
ruff check .
ruff format --check .
pytest
```

Повний validation набір:

```bash
pytest tests/contract/test_history_cli.py
pytest tests/integration/test_history_lifecycle.py
pytest tests/integration/test_history_failures.py
pytest tests/integration/test_history_processes.py
pytest tests/unit/test_history_retention.py tests/unit/test_diagnostics.py
```

Фактичні результати реалізації (2026-12-06):

~~~text
ruff check .                                      PASS
ruff format --check .                             PASS
pytest                                            PASS (241 tests)
~~~

Перевірка 20 процесів виконує паралельні read під час запису, читає кожен operation selector після завершення та підтверджує збереження committed event після аварійного завершення без хибного статусу помилки завдання. Privacy перевірки шукають контрольний секрет у SQLite та у відповіді history; помилка startup cleanup перевіряє один JSON результат і незмінний виклик бізнес-операції.

Після convergence-корекцій (2026-12-06) повний набір має 241 passing tests; додано перевірки 50 ms lock timeout, single-attempt final write, retry scheduling, scoped failed observations, persisted completeness markers, bounded keyset pagination та суворої валідації history selectors.

Після F8 concurrency fix режим SQLite WAL дозволяє довгому snapshot-reader працювати паралельно з короткими event commits. Ініціалізація схеми серіалізована окремим приватним file lock; `busy_timeout` лишається обмеженим 50 ms, event insert не повторюється. `test_twenty_processes_commit_isolated_operation_histories` пройшов п’ять послідовних запусків із 20 writer-процесами, паралельним cleanup/read; усі worker diagnostics були порожні, кожен operation містив start і finish. Повний suite: 241 passed.

Додаткові regression checks підтверджують збереження allowlisted `storage_unavailable` з `job.error` без копіювання error message та відхилення кожного числового поля курсора понад signed SQLite 64-bit діапазон як JSON `invalid_cursor`. Готова схема історії проходить швидку перевірку без ексклюзивного initialization lock; незавершена схема лишається на обмеженому шляху ініціалізації. Race test підтверджує JSON-відповідь без другого `exists()`. Фінальний повний suite: 241 passed.

Після F11 утримання `history.sqlite3.init.lock` окремим процесом завершує створення `HistoryStore` за bounded 50 ms очікуванням із `HistoryError`; CLI history повертає `history_unavailable`, а submit продовжується з history warning і незмінним успішним результатом. Окремий 20-процесний тест пройшов ще п’ять послідовних запусків без worker warnings або відсутніх lifecycle events.

## 1. Correlated successful lifecycle (FR-001–004, SC-001)

Mock submit → queued → processing → succeeded. Зберегти operation_id, idempotency_key та job_id. Виконати status/wait в іншому CLI-процесі з тим самим тимчасовим state directory. Викликати history з кожним selector. Перевірити повну послідовність, ізоляцію operation selector, однакову job-кореляцію та один JSON на stdout. Тайм-аут wait і accepted submit не повинні створити помилкову terminal job подію.

Приклади local-only читання після наповнення fixtures:

```bash
royaltechno history --operation-id 550e8400-e29b-41d4-a716-446655440000
royaltechno history --job-id fixture-job --since 2026-12-06T00:00:00Z --limit 2
```

Job selector потребує тестового ключа зі scope fixtures; transport має відхиляти будь-яке мережеве звернення history. Прочитати решту сторінок через next_cursor, перевірити відсутність дублювань та пропусків у стабільній вибірці. Змінений selector з cursor має дати invalid_cursor.

## 2. Deferral and failure diagnosis (FR-005–006, SC-002)

Mock capacity/queue_full, rate wait, poll not due, 429/503 retry, invalid JSON, policy failure, missing key, transport timeout, ambiguous POST, failed/canceled job та reconciliation. Перевірити етап, джерело, доступний код, delay/condition та request_sequence/attempt. Не повинно бути додаткових POST чи змін чинного backoff. За fixtures оператор має визначити причину й наступну дію протягом п’яти хвилин лише з history.

## 3. Retention (FR-008–009, SC-003)

Керований clock: створити події 119h, 120h−1 microsecond, рівно 120h та 121h; при cleanup зберегти перші дві й видалити останні дві. Перевірити read cutoff навіть до cleanup, startup після 6 днів та погодинний timer без нових подій. Перевірити незмінність submissions, reservations, snapshots та idempotency state. Залишити незавершене завдання старше 5 днів і підтвердити доступність його свіжих подій та робочого стану.

## 4. Nonblocking logging failures (FR-012)

Підставити permission failure, full disk, SQLite busy/corruption і cleanup failure. Порівняти submit/status/wait/cancel/reconcile результати та HTTP call counts зі справним recorder: бізнес-операції продовжуються, outcome/exit code незмінні, warning і history_incomplete присутні. Перевірити помилку фінального запису до emit. history read на пошкодженому store має дати exit 1, а не empty success. Відсутній store — empty success. Несправність окремого робочого StateStore лишається звичайною помилкою операції.

## 5. Concurrency and recovery (SC-004)

20 процесів з різними записами, повтори одного logical submission, паралельний cleanup і read; після завершення порівняти очікувані events та selector isolation. Будь-яка втрата подій має явно позначатися logging warning, а тест на справному сховищі не допускає втрат. Завершити окремий процес аварійно після committed event: подія доступна, missing_finish не означає failed job. Не прив’язувати відхилену операцію з чужим ключем до чужого job.

## 6. Privacy and compatibility (FR-010–011, SC-005)

Вставити контрольні секрети, prompt, URLs з query secrets, authorization, nested error text і confirmation ref. Перевірити відсутність їх у database/journal, history JSON і warnings; дозволені лише safe fields. Перевірити 0700/0600 та відмову на небезпечний store path. Запустити всі наявні contract/integration tests; дозволити тільки погоджені additive operation_id/diagnostics поля. Повна перевірка: ruff check ., ruff format --check ., pytest.

Контракти та поля: [history-cli.md](contracts/history-cli.md), [data-model.md](data-model.md). Нові development залежності та live API ключ не потрібні.

## Analysis-resolution validation

- I1: standalone models/account produce correctly named events and outcome=data, null job identifiers, no copied response payload. Help/history do not record themselves.
- U1: after reader restart, contiguous operation_sequence=1..N with final history_incomplete=false yields full for the operation selector. A proven gap or persisted failure marker yields partial/logging_failure; missing final evidence alone yields unknown/missing_finish. Known filter exclusions yield partial/time_filter; job/submission selectors do not yield full in version 1. Test across pagination.
- I2: T016/T022 validate writer/final-event faults only. Cleanup-specific business continuity, HTTP counts and warnings are validated in T024/T030 after T027 implementation.
