# Один impl у Session
Утверждено: 2026-12-18

Обновление 19.12.2026. Имена из этого проекта позже изменились:

- `Conversation` удалён: ID закреплён за сессией при создании, а тип
  `ConversationId` определён в `sparq-wire`;
- `Outgoing::set_dead_link` теперь называется `set_max_transmissions`;
- `Settings::with_nodelay` и `set_nodelay` удалены, настройки задаёт
  `Settings` с именованными полями;
- `check` и `check_at` теперь называются `update_delay` и
  `next_update_at`;
- вместо `InvalidMtu` возвращаются `MtuTooSmall` и `MtuTooLarge`.

## Задача

У `Session` восемь блоков `impl Session` в восьми файлах `session/`.
Автор просит оставить один блок. Раскладку «файл на группу методов» из
[core-layout.md](core-layout.md) этот проект заменяет.

Все методы в одном блоке заняли бы около 800 строк, а `cargo playbook`
допускает 250 строк кода в файле. Поэтому в `impl Session` остаются
публичные методы. Сборка датаграмм, разбор входа и окно отправки
переходят в методы других типов. Поведение и публичный API не меняются.

После реализации проекта изменился API идентификатора сессии.
Вместо описанного ниже `Conversation` сессия хранит неизменяемый
`ConversationId`. См. [решение от 18.12.2026](workspace.md#состояние-и-ошибки).

## Устройство

### Session

```rust
pub struct Session {
    conversation: Conversation,
    mode: Mode,
    clock: Clock,
    outgoing: Outgoing,
    receiver: Receiver,
    datagram: Datagram,
}
```

- Единственный `impl Session` стоит в `session/state.rs` сразу за
  структурой. В нём 35 публичных методов и два закрытых помощника:
  `with_mode` для конструкторов и `wait` для `check` и `check_at`.
  Публичный метод вызывает методы полей, тело занимает от одной до
  четырёх строк. По оценке файл займёт около 200 строк кода.
- `Default` и `Debug` остаются отдельными блоками `impl` трейтов.
  `Debug` выводится derive: длину буфера печатает `Datagram`.
- Поля, которые читает `Flush`, видны в `session` (`pub(super)`).

### Новые типы

- `Conversation` в `session/conversation.rs`: ID и разрешение принять
  следующий другой ID. Разрешение хранится enum-ом. Метод `check`
  заменяет `check_conv`.
- `Mtu` и `Datagram` в `session/datagram.rs`.
  - `Mtu::try_from(usize)` проверяет MTU один раз, сейчас это делает
    `set_mtu`. Дальше `Mtu` отдаёт MSS и ёмкость буфера.
  - `Datagram` хранит буфер датаграммы и `Mtu`. Метод `push` пишет
    сегмент или сообщает, что сегмент начнёт следующую датаграмму.
    Сейчас эту проверку делает `needs_split` в трёх циклах.
- `Outgoing` в `outgoing/state.rs` собирает `Sender`, `RttEstimator`,
  `CongestionWindow`, `WindowProbe`, задержку, быстрый повтор, контроль
  перегрузки, предел повторов, состояние канала и счётчик повторов по
  таймауту. Файл называется `state.rs`, как в `session/`, потому что
  `outgoing.rs` только объявляет модули. Из `outgoing/` видны
  `Outgoing`, `SendBatch` и `Stamp`, остальные типы снаружи не видны.

  Методы `Outgoing` по группам:
  - очередь и окна: `enqueue`, `window`, `set_window`,
    `remote_window`, `waiting`;
  - настройки: `settings(interval)`, `apply(settings)`,
    `set_minimum_timeout`, `set_fast_resend`, `set_dead_link`,
    `is_dead_link`;
  - вход: `unacknowledged`, `on_segment(wnd, una)`,
    `acknowledge(sn, ts, now, interval)`, `count_fast_acks`,
    `grow_window(mss)`, `tell_window`;
  - расписание: `wait(at, limit)`, сейчас это цикл по сегментам в
    `Session::wait`;
  - сброс: `schedule_probe`, `probes`, `clear_probes`,
    `begin_send(stamp)`, `next_due(&mut batch)`, `sent(&mut batch)`,
    `finish_send(batch, mss)`.
- `SendBatch` переходит из `session/batch.rs` в `outgoing/batch.rs`.
  Кроме общих значений сброса и итога для окна перегрузки, он хранит
  позицию в очереди сегментов в пути. Позиция указывает на следующий
  сегмент для проверки или на подготовленный сегмент, который не
  поместился в датаграмму. Сейчас этот индекс лежит в `Resume::Push`.
- `Stamp` в `outgoing/segment.rs`: conv, время, `ts`, окно и `una`,
  которые сессия пишет в каждый PUSH одного сброса. `Round` получает их
  одним полем вместо четырёх.
- `Segments`, `Input` и `LatestAck` в `session/input.rs`.
  - `Segments::new(data)` проверяет минимальную длину датаграммы.
    `next_segment(&mut conversation)` проверяет conv и разбирает
    следующий сегмент, `consumed` возвращает прочитанные байты.
  - `Input` держит `&mut Outgoing`, `&mut Receiver` и время последнего
    обновления. `apply(segment)` раздаёт сегмент по команде, как
    сейчас `Session::apply`. `finish(mss)` считает быстрые ACK и
    растит окно перегрузки, как сейчас конец `Session::input`.
- `Flush` в `session/flush.rs`. Конструкторы `after(session, tick)`,
  `full` и `acks_only` и сборка датаграмм (`fill_acks`, `fill_probes`,
  `fill_data`, `control_segment`) переходят в один блок
  `impl<'a> Flush<'a>`.

### Новые методы существующих типов

- `Settings::with_nodelay(nodelay, interval, resend, nc)` переводит
  позиционные аргументы KCP в `Settings`, сейчас это тело
  `set_nodelay`.
- `Clock::until_flush(at)` возвращает время до следующего сброса, не
  больше интервала, и заменяет `flush_deadline`.
- `ceil_millis` переходит в `time/millis.rs`.

### Раскладка

```text
crates/core/src/
  session/
    state.rs          Session, единственный impl Session, тест
    conversation.rs   Conversation
    datagram.rs       Mtu, Datagram
    input.rs          Segments, Input, LatestAck
    flush.rs          Flush и сборка датаграмм
  outgoing/
    state.rs          Outgoing
    batch.rs          SendBatch
    queue.rs, segment.rs, rtt.rs, congestion.rs, probe.rs
```

Файлы `session/config.rs`, `send.rs`, `recv.rs`, `schedule.rs` и
`batch.rs` удаляются.

### Что остаётся как есть

- У `Kcp` в фасаде три блока `impl` с разными ограничениями на
  `Output`: без ограничений, `Write` и `AsyncWrite + Unpin`. В один
  блок их можно свести только с `where` на каждом методе. У `Vec` в std
  методы с `T: Clone` тоже стоят в отдельном блоке.
- Тест перехода номеров через 2^32 в `state.rs` заменяет поле
  `outgoing` через `Outgoing::new(first)`, а не поле `sender`.
  Настройки сессии тест ставит после замены, иначе замена их сбросит.

## Состояние и ошибки

Порядок действий внутри операций сохраняется:

- Ошибка посреди датаграммы в `input` оставляет применёнными прежние
  сегменты. Быстрые ACK и рост окна перегрузки тогда не считаются.
- Счётчик повторов по таймауту растёт при подготовке сегмента, флаг
  мёртвого канала ставится после записи сегмента в датаграмму. Если
  `Flush` бросить между подготовкой и записью, флаг не ставится.
- Время для RTT берётся один раз на датаграмму. Часы во время `input`
  не меняются, поэтому значение то же.
- Проверки MTU идут в прежнем порядке и возвращают `InvalidMtu`.

Меняется только вывод `Debug` у `Session`: поля сгруппированы по
новым типам. Формат `Debug` не входит в API.

Число тестов остаётся 206. После каждой задачи проходят `ci/check.sh`
и `cargo playbook`.

## Зависимости

Новых зависимостей нет.

## Задачи

1. Собрать `Outgoing` со `SendBatch` и `Stamp` в `outgoing/`.
   `Session` хранит одно поле `outgoing` вместо десяти.
2. Добавить `Conversation`, `Mtu`, `Datagram`,
   `Settings::with_nodelay` и `Clock::until_flush`.
3. Добавить `Segments` и `Input`, перенести сборку датаграмм в
   `impl Flush`.
4. Свести публичные методы в один `impl Session` в `state.rs`, удалить
   пустые файлы и обновить пути в документации.
