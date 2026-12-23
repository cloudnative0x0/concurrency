# Timed Mutex

<p style="text-align: left">
  <a href="#русский">Русский</a> ・ <a href="#english">English</a>
</p>

---

## Русский

`TimedMutex` даёт одной горутине исключительный доступ к общим данным. Вызывающая сторона выбирает, сколько ждать освобождения мьютекса. Например, узел может отложить сборку блока, если очередь транзакций занята дольше 20 мс.

### Как это устроено

Мьютекс готов к работе сразу после объявления. При первом обращении `sync.Once` создаёт канал ёмкостью один. Пустой канал означает, что мьютекс свободен. Успешная отправка занимает единственное место, а `Unlock` освобождает его чтением из канала.

`TryLockFor` сначала вызывает `TryLock`. Если место свободно, таймер не нужен. Если мьютекс занят и время ожидания положительно, `select` ждёт отправки в канал или сигнала таймера. Если обе операции готовы одновременно, возможен любой результат. После возврата `false` попытка завершена и не сможет захватить мьютекс позже.

### Блокчейн-пример. Снимок очереди транзакций

Сборщик блока копирует идентификаторы транзакций под блокировкой. Если очередь занята слишком долго, сборщик пропускает текущую попытку. Пустая очередь и неудачный захват различаются по второму возвращаемому значению.

```go
type Mempool struct {
	mu  TimedMutex
	ids []string
}

func (p *Mempool) Snapshot() ([]string, bool) {
	if !p.mu.TryLockFor(20 * time.Millisecond) {
		return nil, false
	}
	defer p.mu.Unlock()

	return append([]string(nil), p.ids...), true
}
```

Все изменения `ids` должны проходить под тем же мьютексом. Копия среза позволяет собирать блок после выхода из `Snapshot`, пока другие горутины добавляют транзакции.

### Операции

| Сигнатура | Что делает |
|---|---|
| `Lock()` | Ждёт захвата без ограничения времени |
| `TryLock() bool` | Делает одну попытку без ожидания |
| `TryLockFor(timeout time.Duration) bool` | Ждёт захвата до срабатывания таймера. При `timeout <= 0` работает как `TryLock` |
| `Unlock()` | Освобождает мьютекс. Вызов на свободном мьютексе вызывает панику |

### Практические правила

- Тайм-аут ограничивает ожидание захвата. После успеха мьютекс останется занят до явного `Unlock`.
- Вызывайте `Unlock` ровно один раз после успеха. После `false` можно случайно освободить чужую блокировку.
- Не копируйте мьютекс после первого использования. Передавайте указатель.
- Если ждать можно без ограничения, для обычного кода достаточно `sync.Mutex`.

### Проверка

Из корня проекта запустите `go test -race ./sync/timed_mutex`.

---

## English

`TimedMutex` gives one goroutine exclusive access to shared data. The caller chooses how long to wait for the lock. For example, a node can defer block assembly if the transaction pool stays busy for more than 20 ms.

### How it works

The zero value is ready to use. On first use, `sync.Once` creates a channel with capacity one. An empty channel means the mutex is free. A successful send fills the only slot, and `Unlock` frees it by receiving from the channel.

`TryLockFor` calls `TryLock` first. An uncontended acquisition needs no timer. If the mutex is busy and the timeout is positive, a `select` waits for either a send or the timer. If both are ready at once, either outcome is possible. Once the call returns `false`, the attempt is over and cannot acquire the lock later.

### Blockchain example. Taking a transaction pool snapshot

The block builder copies transaction IDs while holding the lock. If the pool stays busy too long, the builder skips this attempt. The second return value distinguishes an empty pool from a failed acquisition.

```go
type Mempool struct {
	mu  TimedMutex
	ids []string
}

func (p *Mempool) Snapshot() ([]string, bool) {
	if !p.mu.TryLockFor(20 * time.Millisecond) {
		return nil, false
	}
	defer p.mu.Unlock()

	return append([]string(nil), p.ids...), true
}
```

All updates to `ids` must use the same mutex. Copying the slice lets the caller build a block after `Snapshot` returns while other goroutines add transactions.

### Operations

| Signature | Behavior |
|---|---|
| `Lock()` | Waits indefinitely for the lock |
| `TryLock() bool` | Makes one immediate attempt |
| `TryLockFor(timeout time.Duration) bool` | Waits for the lock until the timer fires. Equivalent to `TryLock` for `timeout <= 0` |
| `Unlock()` | Releases the lock. Panics if the mutex is already free |

### Usage rules

- The timeout bounds the wait for acquisition. Once acquired, the mutex stays locked until an explicit `Unlock`.
- Call `Unlock` exactly once after success. Calling it after `false` may release another goroutine’s lock.
- Pass a pointer to the mutex. Never copy it after first use.
- Use `sync.Mutex` for ordinary critical sections when waiting indefinitely is acceptable.

### Testing

Run `go test -race ./sync/timed_mutex` from the project root.
