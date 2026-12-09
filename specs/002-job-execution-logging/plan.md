# Implementation Plan: Історія виконання завдань

**Branch**: `002-job-execution-logging` | **Date**: 2026-12-06 | **Spec**: [spec.md](spec.md)

**Input**: `specs/002-job-execution-logging/spec.md`, включно з двома погодженими уточненнями.

## Summary

Додати пов’язану історію операцій, спроб, відкладень і помилок зі строком зберігання 120 годин та команду `royaltechno history` із JSON-результатом. Використати окреме локальне сховище SQLite, явний контекст операції та безпечний адаптер подій. Збої історії дають попередження, але не змінюють виконання завдань, повтори чи відомий результат.

## Technical Context

**Language/Version**: Python 3.13+.

**Primary Dependencies**: наявний httpx; argparse, sqlite3, uuid, datetime, threading зі стандартної бібліотеки; нових runtime-залежностей немає.

**Storage**: `history.sqlite3` у каталозі `ROYALTECHNO_STATE_DIR` або `~/.local/state/royaltechno`; окремо від робочого StateStore, без спільних транзакцій чи каскадних видалень.

**Testing**: pytest з mocked transport, керованими годинниками та окремими процесами; Ruff.

**Target Platform**: наявні macOS/Linux CLI середовища; Windows не додається, оскільки поточний StateStore використовує fcntl.

**Project Type**: installable CLI package.

**Performance Goals**: перевірити 20 одночасних записів без змішування подій; запис події має обмежений час очікування блокування 50 мс, без власних повторів; запити історії сторінками до 1000 подій.

**Constraints**: збереження події підтверджується лише після commit; за несправності сховища можлива неповна історія з явним попередженням. Логування не виконується всередині критичних транзакцій робочого стану й не використовує бюджет мережевих повторів. Секрети та вміст запитів не копіюються.

**Scale/Scope**: один локальний користувач, декілька CLI-процесів, п’ятиденне вікно; жодного сервера, централізованого збору чи нового зовнішнього API. Дисковий обсяг залежить від фактичного потоку подій; квота не видаляє непрострочені події.

## Constitution Check

*Перед Phase 0: PASS. Повторно після Phase 1: PASS; винятків немає.*

| Принцип | Перевірка дизайну |
|---|---|
| I — Python compatibility | Усі нові компоненти підтримують 3.13+. |
| II — Package structure | Runtime лише у src/royaltechno, без нових залежностей. |
| III — Tested behavior | Контрактні й інтеграційні перевірки, mocked HTTP; жодних платних live jobs. |
| IV — Code quality | Під час реалізації обов’язкові Ruff і pytest. |
| V — Specification first | План базується на spec і Clarifications; tasks та реалізація — наступні фази. |
| VI — Resilience and secrets | Слухачі спостерігають за чинними рішеннями scheduler; не змінюють ліміти, idempotency чи повтори; секрети виключено. |
| VII — CLI interface | history — CLI-команда; поточний JSON доповнюється operation_id і diagnostics без зміни outcome/exit code. |
| VIII — Upstream version | RoyalTechno v1 не змінюється; перегляд живого контракту залишається release gate або перед зміною API-поведінки. |
| IX — Configurable API policy | Нових налаштувань API немає; 120 годин — вимога функції. Поточна policy не змінюється. |

## Project Structure

### Documentation (this feature)

```text
specs/002-job-execution-logging/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/history-cli.md
└── checklists/requirements.md
```

`tasks.md` створюється наступною командою speckit-tasks.

### Source Code (repository root)

```text
src/royaltechno/
├── history.py          # новий: сховище, пошук, очищення
├── diagnostics.py      # новий: контекст, allowlist, безпечний recorder
├── cli.py              # operation scope, JSON diagnostics, history routing
├── job_service.py      # кореляція та події бізнес-рішень
├── scheduler.py        # реальні спроби, затримки, результати звернень
├── state.py            # повторне використання state_directory; стан не очищати
└── api_v1.py           # транспорт лишається джерелом типізованих результатів

tests/
├── unit/               # нові: sanitation, порядок, retention
├── contract/           # history CLI та additive output compatibility
└── integration/        # lifecycle, process concurrency, failures, recovery
```

**Structure Decision**: Розширити поточний пакет двома внутрішніми модулями. Передавати recorder явно в JobService/Scheduler з безпечним no-op default для наявних внутрішніх викликів. CLI створює контекст до перевірки аргументів, policy, ключа та читання input, щоб відмови також мали operation_id. Довідка й history не записують події власного читання.

## Phase 0 — Research

Рішення та альтернативи описано в [research.md](research.md). Невизначених технічних рішень немає. Джерела — поточний код, constitution і уточнена spec; зміни зовнішнього протоколу не потрібні.

## Phase 1 — Design

1. Реалізувати незалежне event store з версією схеми, короткими транзакціями, індексами, обмеженим busy timeout і без автоматичного видалення пошкодженого сховища.
2. Створювати UUID operation_id на вході CLI. Пов’язувати прийняті logical submission/job лише після перевірки ownership та успішного збереження факту в робочому стані. Зв’язки історії — похідні, не джерело авторизації чи підстави подання.
3. JobService фіксує validation, admission, ambiguous submission, state observation, reconciliation, cancellation; Scheduler — окремі transport attempts та фактичні причини очікування. Не дублювати POST-повтори: вони належать JobService, GET-повтори — Scheduler.
4. Recorder приймає лише типізовані поля, перетворює відомі помилки на безпечні шаблони й накопичує bounded diagnostics. Непередбачені помилки recorder не виходять у бізнес-операцію. Фінальна подія передує єдиному emit; помилки завершального flush/close також відображаються до emit.
5. Очищення на старті, а для довгих операцій — maintenance timer раз на годину, незалежний від надходження подій. SQLite connection належить своєму потоку; таймер не тримає процес після завершення. Очищення видаляє лише expired events і непотрібні expired links, не робочий стан. Помилки maintenance потрапляють у thread-safe diagnostics.
6. history обходить створення API, scheduler, StateStore та перевірку API policy; лише читання локальної історії, очищення і валідація фільтрів. Для job/idempotency selectors потрібен API key лише для локального scope; operation UUID доступний без ключа, у межах OS-доступу до сховища.

Модель: [data-model.md](data-model.md). Контракт: [contracts/history-cli.md](contracts/history-cli.md). Перевірки: [quickstart.md](quickstart.md).

## Complexity Tracking

Порушень constitution немає. Окремий файл SQLite потрібний для ізоляції помилок діагностики від робочого стану. Додатковий maintenance timer потрібний для очищення навіть під час тривалого блокувального звернення; окремий daemon service не потрібний.

## Analysis resolutions: I1, U1, I2

Record standalone models/account as their own operations (success outcome=data), with null job/submission IDs and no response payload. Keep help/history excluded.

Assign operation_sequence before every intended event write. Persist sticky history_incomplete and a safe failure code on the final event; allow one best-effort final write after recorder degradation. Use the exact completeness algorithm in data-model.md: Persisted completeness evidence. Only a proven complete operation can be full; job/idempotency lifetime remains unknown unless a known gap makes it partial.

US2 failure tests cover writer/final-event faults. Startup/hourly cleanup fault tests belong to US3 T024/T030 after T027 implementation, not to the US2 checkpoint.
