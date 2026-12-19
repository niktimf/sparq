# Раскладка sparq-core и тестов
Утверждено: 2026-12-17

## Задача

По дереву файлов `sparq-wire` видно, где что лежит: пять файлов, в
каждом одно понятие. По дереву `sparq-core` и тестов этого не видно.
Нужно разложить ядро и тесты так, чтобы по пути файла было понятно, что
в нём лежит и где искать тест на поведение. Поведение и публичный API не
меняются.

Что сейчас мешает:

- В `crates/core/src/session/` лежат 15 модулей в одной папке. Среди
  них компоненты состояния (очередь отправки, приём, таймеры сегментов,
  RTO, окно перегрузки, проба окна, часы), числа заголовка, настройки и
  файлы с методами `Session`.
- Тип `Flush` объявлен в `transmit.rs`, а в `flush.rs` лежит подготовка
  окна отправки. Метод `check` лежит в `send.rs`.
- `session.rs` объявляет модули и при этом хранит структуру `Session`.
  У wire корень модуля содержит только `mod` и `pub use`.
- Тесты ядра лежат в пяти местах: `session/tests.rs`,
  `session/tests/support.rs`, `session/tests/bugs.rs` с помощником
  `bugs/exchange.rs`, `congestion/tests.rs` и
  `crates/core/tests/integration_tests/`. Тест частичной записи из
  `bugs.rs` вызывает только публичный API, но лежит среди юнит-тестов.
- В `integration_tests/main.rs` ядра и wire лежат сами тесты, хотя
  `main.rs` должен только объявлять модули.
- Помощники тестов фасада названы по темам. `one_packet` из
  `support/delivery.rs` берут восемь модулей, а `sender` из
  `support/limits.rs` только один. `support/mod.rs` хранит `Outbox`.
- Нигде не записано, тест какого поведения в каком крейте лежит.

## Устройство

### Крейты

Новых крейтов не добавляем.

- Компоненты ядра нужны только `Session`, другого потребителя у них нет.
  В отдельном крейте их типы пришлось бы сделать `pub`, и они вошли бы в
  API.
- Wire отделён, потому что формат разбирают без сессии. У частей ядра
  такого использования нет.
- Запрет Tokio в ядре и wire уже проверяет `ci/check.sh`.

### Модули ядра

После этой раскладки `serial.rs` переехал в `sparq-wire`. Преобразование
времени сессии в отметку заголовка осталось в ядре. См.
[типы и поля заголовка](header.md).

Методы `Session` потом собраны в один `impl` в `session/state.rs` по
проекту [session-types.md](session-types.md). 18.12.2026 `peeksize`,
`check` и `check_at` переименованы в `next_message_len`, `update_delay`
и `next_update_at`, а `move_buf`, `input_conv` и `waiting_conv` удалены.

```text
crates/core/src/
  lib.rs              mod и pub use
  error.rs            Error, KcpResult
  settings.rs         Settings, Latency, FastResend, CongestionControl, Mode
  serial.rs           SequenceNumber, Timestamp
  time.rs             mod и use
  time/
    moment.rs         Moment
    millis.rs         whole_millis, div_millis
    clock.rs          Clock, Reading, Tick
  outgoing.rs         mod и use
  outgoing/
    queue.rs          Sender: очередь и сегменты в пути
    segment.rs        OutgoingSegment, Round, Transmission
    rtt.rs            RttEstimator
    congestion.rs     CongestionWindow и его тест
    probe.rs          WindowProbe
  incoming.rs         Receiver: окно приёма, сборка сообщений, ACK
  session.rs          mod и pub use
  session/
    state.rs          Session: поля, конструкторы, Debug, тест
    config.rs         настройки, окна, MTU
    input.rs          input, input_conv, waiting_conv
    send.rs           send
    recv.rs           recv, peeksize, move_buf
    schedule.rs       check, check_at
    flush.rs          Flush, update, update_at, flush, flush_ack
    batch.rs          SendBatch: окно отправки одного сброса
```

- `serial.rs` хранит 32-битные числа заголовка, которые переходят через
  ноль и сравниваются по полуобороту.
- `time/` хранит время сессии из проекта
  [session-time.md](session-time.md).
- `outgoing/` хранит то, что решает, когда и что отправить, а
  `incoming.rs` хранит то, что собирает принятое. Эти модули видны в
  крейте как `pub(crate)` и не знают о `Session`.
- В `session/` лежат только методы `Session`, файл на группу операций.
  В `flush.rs` собраны все методы, которые возвращают `Flush`.

Файлы переносятся вместе с кодом. Типы и функции не переименовываются.
Меняются пути `use` и видимость, а тела функций остаются прежними, кроме
трёх мест:

- поля `Session` в `state.rs` получают `pub(super)`, чтобы остальные
  файлы `session/` читали их, как сейчас читают дочерние модули;
- `Timestamp::of` берёт миллисекунды через метод `Moment`, потому что
  поле `Moment` станет недоступно из `serial.rs`;
- `FASTACK_CONSERVE` становится константой `FastResend::CONSERVE`, а
  `MIN_RECEIVE_WINDOW` константой `Receiver::MIN_WINDOW`. В
  `settings.rs` уже пять видимых элементов, ещё две константы превысили
  бы предел `cargo playbook`.

### Где лежит тест

- `sparq-wire`: кодек сегмента.
- `sparq-core`, `mod tests` внизу файла модуля: случаи, которые через
  API не получить за разумное время. Переход номеров через 2^32 без 2^32
  сегментов и рост окна перегрузки за два миллиона ACK.
- `sparq-core`, `tests/integration_tests/`: договор `Session` и
  `Flush`. Порядок датаграмм, отмена отправки, ACK в пределах MTU,
  `NeedUpdate`, настройки, частичная запись в поток.
- `sparq`, `tests/integration_tests/`: поведение KCP через `Kcp`,
  которым будет пользоваться glimmer. Доставка, повторы, окна, время,
  сравнение с C, запись через `Write` и `AsyncWrite`. Фасад сам ничего
  не решает, поэтому эти тесты проверяют ядро.

Это правило записывается в `docs/test-plan.md`.

### Раскладка тестов

- `integration_tests/main.rs` во всех крейтах только объявляет модули.
  Тесты из `main.rs` ядра переходят в `flush.rs`, а тест сессии по
  умолчанию в `settings.rs`. Тесты из `main.rs` wire переходят в
  `segment.rs`.
- Тест из `session/tests/bugs.rs` переходит в
  `crates/core/tests/integration_tests/send.rs`, его помощники в
  `support.rs` рядом. Юнит-тесты стоят блоком `mod tests` внизу
  файла модуля, как в эталоне плейбука: переход номеров через 2^32 в
  `session/state.rs`, рост окна в `outgoing/congestion.rs`. Папка
  `session/tests/` и файл `congestion/tests.rs` удаляются.
- В `support/` фасада лежат помощники, которые берут два модуля и
  больше, файл на роль:
  - `outbox.rs`: `Outbox` с `Write` и `AsyncWrite`;
  - `sessions.rs`: `session`, `stream`;
  - `expect.rs`: `one_packet`, `expect_message`, `expect_empty`;
  - `payload.rs`: `payload`;
  - `segment.rs`: кодер сегментов для тестов;
  - `timers.rs`: `push_times`, `push_offsets`, `retry_offsets`.
- Помощник одного модуля лежит в этом модуле выше первого теста,
  который его вызывает: `Link`, `configure`, `messages` и `retry` в
  `delivery.rs`, `sender` в `limits.rs`, `read_after_short_buffer` в
  `fragmentation.rs`, `reject_then_receive` в `input.rs`, `ready` в
  `output.rs`. `support/mod.rs` только объявляет модули.

## Состояние и ошибки

Код функций не меняется, поэтому поведение тоже. Число тестов до и после
совпадает: сейчас 206 с `--all-features`. После каждой задачи проходят
`ci/check.sh` и `cargo playbook`.

## Зависимости

Новых зависимостей нет.

## Задачи

1. Разложить модули ядра по дереву выше и обновить ссылки на пути в
   документации.
2. Разложить тесты ядра и wire.
3. Перенести фасад из корня в `crates/sparq/`. В корне остаются список
   крейтов, документация и CI.
4. Разложить помощники тестов фасада.
5. Записать в `docs/test-plan.md`, какой тест в каком крейте лежит.

## Решения автора

- Фасад переносится в `crates/sparq/`, имя пакета остаётся `sparq`.
- Тесты поведения KCP остаются в фасаде.
