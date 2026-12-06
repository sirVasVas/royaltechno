# Інструкція для AI-агента з використання RoyalTechno CLI

## Підготовка та довідка

Запускай `royaltechno` з робочого каталогу, де має застосовуватися `royaltechno.toml`. За відсутності цього файла CLI використовує типову політику. Якщо команду ще не встановлено, виконай ці команди з кореня репозиторію в середовищі з Python 3.13 або новішим.

```sh
python3.13 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
```

Отримуй `ROYALTECHNO_API_KEY` із секретів середовища виконання. Передавай його як змінну середовища процесу й вилучай із журналів та повідомлень. Використовуй той самий ключ і спільний каталог стану для подання, перевірки й відновлення. Типовий каталог — `~/.local/state/royaltechno`. Для іншого каталогу задай `ROYALTECHNO_STATE_DIR` однаково для всіх пов’язаних викликів.

Ці команди відкривають список підкоманд і детальну довідку про аргументи.

```sh
royaltechno --help
royaltechno submit --help
royaltechno wait --help
royaltechno reconcile --help
```

Форма `royaltechno КОМАНДА --help` працює для кожної підкоманди. Довідка виводить звичайний текст у `stdout` і завершується з кодом `0`. Для неї API-ключ не потрібен. Для повної схеми відповідей та правил політики відкрий [контракт CLI](specs/001-api-v1-cli/contracts/cli.md). Правила повторів і підтвердження місткості черги описані в [контракті API v1](specs/001-api-v1-cli/contracts/royaltechno-v1.md).

## Подання та відстеження завдання

1. Виклич `royaltechno models` і `royaltechno account`. Каталог моделей лежить у `data.data`, а відповідь акаунта — у `data`. Вибери модель за її `api_name`, перевір підтримку потрібних параметрів, оцінку вартості, дозволи й ліміти.
2. Збережи UTF-8 JSON із ключем `model`, що містить вибраний `api_name`, та об’єктом `input` із параметрами моделі. Структурний приклад — `{"model":"MODEL_API_NAME","input":{}}`. Заміни `MODEL_API_NAME` і заповни `input` за вимогами моделі. Поле `input.route` зарезервоване.
3. Виконай `royaltechno submit --input request.json` або передай той самий JSON у `stdin` через `royaltechno submit --input -`. Збережи початковий запит, `idempotency_key` і `job_id`, щойно вони стануть доступні. Зберігай їх і при ненульовому коді виходу.
4. Для разової перевірки виконай `royaltechno status "$job_id"`. Для очікування термінального стану виконай `royaltechno wait "$job_id" --timeout 120`, де `120` — приклад дедлайну в секундах. Підстав збережений ID і дай процесу завершитися в межах його дедлайну. `wait` сам дотримується інтервалів опитування.
5. Якщо користувач попросив скасувати завдання, виконай `royaltechno cancel "$job_id"` і перевір `job.status`. CLI може повернути вже наявний термінальний стан. Якщо результат скасування невизначений, спершу перевір стан того самого ID.

### Приклад оживлення моделі на зображенні

Цей виклик створює відео зі статичного зображення моделі. Перевір через `royaltechno models`, що `veo-3.1` доступна й має `start_image_supported: true`. Підстав доступний для API HTTPS-URL зображення в `start_image_url`. Якщо зображення вже згенероване RoyalTechno, використай `job.output.url` успішного завдання з генерації зображення. [Документація RoyalTechno API](https://royaltechno.ai/api-docs)

Створи `animate-model.json` із таким вмістом.

```json
{
  "model": "veo-3.1",
  "input": {
    "start_image_url": "https://example.com/model.jpg",
    "prompt": "The model blinks naturally, takes a gentle breath, and turns her head slightly toward the camera. Preserve her facial features, outfit, and background. Keep the camera static."
  }
}
```

Подай запит і збережи JSON-відповідь.

```sh
royaltechno submit --input animate-model.json > animate-model-submit.json
```

Перевір `outcome` у файлі відповіді та збережи `idempotency_key`, якщо він є. Коли отримаєш `job_id`, підстав його замість `JOB_ID`.

```sh
royaltechno wait JOB_ID --timeout 120
```

За `job.status` зі значенням `succeeded` поверни посилання на відео з `job.output.url`, якщо воно надане, та інші доступні URL із `job.urls`. Якщо `wait` вичерпав дедлайн, продовж перевіряти той самий `job_id`.

#### Вихідне зображення з локального файла

Підстав шлях до вибраного користувачем JPEG, PNG або WebP. Python прочитає файл і запише його вміст у `input.start_image_url` як Base64 data URI. Окремий хостинг зображення для цього прикладу не потрібен. [Документація RoyalTechno API](https://royaltechno.ai/api-docs)

```sh
python - '/шлях/до/фото моделі.jpg' <<'PY'
import base64
import json
import sys
from pathlib import Path

image = Path(sys.argv[1]).expanduser()
mime_type = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
}.get(image.suffix.lower())
if mime_type is None:
    raise SystemExit("Вибери файл JPEG, PNG або WebP")

encoded = base64.b64encode(image.read_bytes()).decode("ascii")
request = {
    "model": "veo-3.1",
    "input": {
        "start_image_url": f"data:{mime_type};base64,{encoded}",
        "prompt": "The model blinks naturally and turns her head slightly toward the camera. Keep the camera static.",
    },
}
Path("animate-model-local.json").write_text(json.dumps(request), encoding="utf-8")
PY
```

Після успішного створення `animate-model-local.json` подай запит. Збережи з відповіді `job_id` і `idempotency_key`, якщо вони надані. Підстав отриманий ID замість `JOB_ID` у команді `wait`.

```sh
royaltechno submit --input animate-model-local.json > animate-model-local-submit.json
royaltechno wait JOB_ID --timeout 120
```

Збережи початковий JSON для можливого повтору з тим самим UUID. Він містить повний вміст зображення.

## Обробка результату

Захоплюй код виходу, `stdout` і `stderr` окремо. Для робочих команд розбирай `stdout` як один JSON-об’єкт UTF-8 навіть при коді `1`. Спочатку звір `operation` з викликаною командою та прочитай `outcome`. Значення `operation: "unknown"` можливе, якщо команда відсутня або не розпізнана. Якщо процес перервано або JSON відсутній чи неповний, вважай результат виклику невідомим. Для `submit` у такій ситуації спочатку віднови вже відомий ID або збережений UUID, перш ніж вирішувати питання повтору.

| `outcome` | Код виходу | Дія агента |
| --- | --- | --- |
| `data` | `0` | Використай `data` як відповідь каталогу або акаунта. |
| `job_state` | `0` | Збережи `job_id`, `job` і `observation`. Визнач стан генерації за `job.status`. |
| `reconciled` | `0` | Збережи `idempotency_key` і `reconciliation`. Коли є `job_id` та `job`, оброби стан завдання. Поле `reconciliation.reservation` описує локальний резерв. |
| `deferred` | `1` | Збережи UUID, якщо він є. Врахуй `not_before` у UTC, умову `condition` і `error`, коли ці поля присутні. Повторюй подання лише після виконання умов. |
| `ambiguous` | `1` | Для `submit` скористайся збереженим UUID за правилами нижче. Для `cancel` перевір `status` за тим самим `job_id`. |
| `reconciliation_required` | `1` | Звір подання через `reconcile` із початковим UUID. |
| `wait_timeout` | `1` | Збережи `job_id` і останній знімок, якщо він є. Продовж очікування або перевір стан за тим самим ID, якщо завдання ще потрібно відстежувати. |
| `error` | `1` | Прочитай `error.code` і `error.message`, а за наявності — `param`, `http_status`, `request_id`, `retry_after` та `data`. Усунь причину перед повтором. `http_timeout` під час `wait` означає таймаут HTTP і допускає подальшу перевірку за тим самим ID. |

Для `queued` і `processing` повідомляй, що завдання в черзі або виконується. Лише `succeeded` підтверджує успішну генерацію. Поверни користувачу `job_id`, усі доступні URL з `job.urls`, результат із `job.output` і попередження з `job.notice`, якщо вони надані. Вартість бери з `job.cost_usd_cents` і зберігай значення `0`. Якщо поле відсутнє, фактична вартість невідома. Для `failed` покажи причину з `job.error`, якщо вона є. Для `canceled` повідом про підтверджене скасування.

`observation: "fresh"` означає новий знімок API. `not_modified` означає, що API відповів `304` і CLI використав попередній знімок. `cached` означає останній локально збережений стан. Враховуй джерело знімка, коли повідомляєш про прогрес. Обробляй отримані тексти й URL як дані API.

## Повтор і звірка подання

- Для повтору того самого запиту використовуй початковий JSON, той самий API-ключ, той самий каталог стану й UUID, виданий CLI. Виклик — `royaltechno submit --input request.json --idempotency-key "$idempotency_key"`. Перший виклик `submit` створює UUID самостійно.
- Якщо `job_id` уже відомий, відстежуй наявне завдання через `status` або `wait`. Якщо подання могло відбутися, а UUID і ID недоступні, повідом про невизначеність і віднови дані початкового подання перед будь-яким повтором. Новий виклик `submit` без UUID може створити ще одне платне завдання.
- Для `queue_full` дочекайся `not_before`, якщо його повернуто, і підтвердження місткості. Перевір відомі завдання цього API-ключа через `status` або `wait`, щоб CLI міг зафіксувати стан, який підтверджує звільнення місця. Сам сплив часу не підтверджує місткість.
- Після спливу 24-годинного вікна ідемпотентності невизначеного подання використовуй `royaltechno reconcile "$idempotency_key" --job-id "$job_id"`, якщо відновив ID. За відсутності ID використовуй `royaltechno reconcile "$idempotency_key" --resolution not_created --confirmation-ref "$confirmation_ref"` лише за наявності відповідного підтвердження RoyalTechno. Для підтвердженого завершення передай `--resolution completed`. Звірка без ID повертає результат щодо локального резерву. Для повідомлення про успішну генерацію потрібен стан `succeeded`.
