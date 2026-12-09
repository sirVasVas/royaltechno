# Research: Історія виконання завдань

**Date**: 2026-12-06

## Sources and scope

Локальні джерела: `src/royaltechno/cli.py`, `job_service.py`, `scheduler.py`, `state.py`, `api_v1.py`, `pyproject.toml`, constitution та уточнена spec. План не змінює зовнішній RoyalTechno API і не фіксує нових припущень про живі ліміти чи моделі.

## 1. Durable history and failure isolation

**Decision**: окремий SQLite-файл у чинному state directory; стандартна бібліотека, короткі транзакції, journal mode DELETE і synchronous FULL, busy timeout 50 мс, без повторів writer. Після першого збою recorder може вимкнути writer до завершення поточної операції, зберігши причину неповноти. Наступний запуск пробує знову.

**Rationale**: StateStore вже розв’язує іншу задачу — коректність подання та shared scheduling. Збій історії не має відкочувати ці транзакції. Звичайний rollback journal спрощує permissions і очищення супутніх файлів; на 20 процесах короткі транзакції перевіряються contention-тестами. Успішно committed події переживають перезапуск.

**Alternatives considered**: спільні таблиці StateStore створюють зайву залежність від його доступності; текстові файли потребують окремої індексації, блокувань і складнішого точного retention; зовнішній collector виходить за scope.

## 2. Correlation and integration boundaries

**Decision**: UUID operation_id до validation; явний recorder у JobService/Scheduler; safe scope key hash залишається внутрішнім. Логічне подання ідентифікується чинним idempotency key, завдання — job_id у межах scope. Для подій до отримання job_id застосовуються збережені correlation links.

**Rationale**: CLI має ранні повернення до створення сервісу; лише service-level logging їх пропустить. POST dispatch/retry контролює JobService, GET retry і polling — Scheduler. Кореляція не повинна змінювати ці механізми. Для status чужого/невідомого локально job історія починається з наявних спостережень, без вигаданого submit.

**Alternatives considered**: глобальний mutable logger змішує контексти; лише HTTP logging не пояснює локальне відкладення; лише job_id не охоплює validation та ambiguous submission.

## 3. Privacy and failure diagnostics

**Decision**: allowlist scalar fields, контрольовані enum/template descriptions; жодних raw exceptions, argv, request/response bodies, URL чи headers. Невідомий upstream code зберігати як unknown, а не довільний текст; з відомих відповідей витягати лише документовані безпечні поля. Не копіювати snapshot, prompt, confirmation-ref або шляхи input.

**Rationale**: існуючі винятки можуть містити довільні відомості від зовнішнього сервісу. Загальна regex-redaction не гарантує видалення приватного вмісту. Корисні stage/source/status/retry data доступні без raw payload.

**Alternatives considered**: повний traceback та тіла відповідей несумісні з FR-010; приховування всіх кодів позбавляє діагностику корисної причини.

## 4. Retention and event order

**Decision**: UTC epoch microseconds для порівняння віку, UTC RFC3339 для JSON. Події expired при occurred_at <= now - 120h; startup cleanup та погодинний maintenance. Звичайне читання також виключає expired events навіть до фізичного видалення. Порядок (occurred_at, event_id), де event_id — глобальний AUTOINCREMENT; послідовність означає порядок спостереження/commit, не доведену причинність між процесами.

**Rationale**: календарні доби та часові пояси не відповідають рухомим 120 годинам. Системний годинник є джерелом часу; при стрибку годинника гарантії реального віку обмежені, а порядок однакових timestamps стабільний. Очищення не потребує надходження нових подій.

**Alternatives considered**: щоденна ротація може передчасно видалити свіжі події; відлік від завершення залишає довгі завдання без обмеження retention.

## 5. Query interface and output compatibility

**Decision**: окрема local-only history команда з одним selector, часовими фільтрами та cursor pagination. Поточні команди отримують additive operation_id і diagnostics; їхній outcome та exit code не змінюються через збій logging. history повертає error/exit 1, якщо саме читання історії неможливе.

**Rationale**: погоджено JSON CLI; читання не має викликати мережу або залежати від чинної policy. Читання помилкового сховища не можна видавати за порожню історію. Пагінація не обрізає історію мовчки.

**Alternatives considered**: необмежений JSON може вичерпати пам’ять; вимога ключа для operation lookup не дозволила б дослідити missing_api_key validation.

## Integration audit

Незалежна read-only перевірка коду підтвердила рішення. `JobService.status()` може повторно викликати себе після PollNotDue, а `wait()` багаторазово викликає status: для вкладених викликів зберігати один operation context і лише одну operation_finished. Не записувати кожну ітерацію короткого dispatch-очікування; фіксувати початок очікування, зміну причини та відновлення. Окремі бази не забезпечують атомарність зміни робочого стану та event commit: аварія між ними може залишити gap, тому невідому повноту не можна оголошувати full.

## Research outcome

Усі рішення визначено; NEEDS CLARIFICATION відсутні. Реалізація має перевірити contention, bounded failures і приватність; тестове відтворення інцидентів не потребує платних звернень.

## Analysis follow-up decisions

**Decision**: Record models/account without payload using explicit operation names and outcome=data. Persist operation_sequence plus a final sticky history_incomplete marker. Permit one final best-effort write after ordinary writer shutdown; no retries.

**Rationale**: A later process cannot read old stdout warnings. Contiguous sequences and a successful final marker establish operation completeness; missing evidence must remain unknown. Job lifetime completeness cannot be proved from retained operations alone.

**Alternatives considered**: Treating start/finish alone as proof misses intermediate losses; recovering prior warnings from stdout is unavailable; a separate operation-summary table is unnecessary.
