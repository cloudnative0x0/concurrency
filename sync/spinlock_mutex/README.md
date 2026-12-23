# Spinlock Mutex

<p style="text-align: left">
  <a href="#русский">Русский</a> ・ <a href="#english">English</a>
</p>

---

## Русский

`SpinlockMutex` защищает короткую критическую секцию. Пока блокировка занята, ожидающая горутина периодически проверяет её состояние и уступает процессор другим горутинам. Даже с такой уступкой ожидание расходует процессорное время.

### Как устроен захват

Нулевое значение готово к работе. Состояние хранится в одном `atomic.Bool`. Значение `false` означает, что мьютекс свободен.

1. `TryLock` атомарно меняет `false` на `true` через `CompareAndSwap`. Если за свободный мьютекс одновременно борются несколько горутин, захватить его до следующего `Unlock` сможет только одна.
2. Если первая попытка не удалась, `Lock` проверяет флаг через `Load`. Пока флаг установлен, горутина вызывает `runtime.Gosched()`. Так ей не приходится на каждой итерации пытаться изменить занятый флаг.
3. Увидев `false`, горутина повторяет `TryLock`. Между чтением и захватом её может опередить другой участник.
4. `Unlock` сбрасывает флаг через `Swap(false)`. Предыдущее значение позволяет обнаружить попытку освободить уже свободный мьютекс.

Очереди ожидающих нет. Порядок захвата не гарантирован, и отдельная горутина может ждать неопределённо долго.

### Блокчейн-пример. Высота и хеш последнего блока

Узел хранит высоту и хеш последнего принятого блока. Если обновлять эти поля по отдельности без общей блокировки, читатель может получить новую высоту со старым хешем. Метод `Snapshot` читает оба поля под тем же мьютексом, что и `Advance`.

```go
type ChainTip struct {
	mu     SpinlockMutex
	height uint64
	hash   [32]byte
}

func (tip *ChainTip) Advance(height uint64, hash [32]byte) bool {
	tip.mu.Lock()
	defer tip.mu.Unlock()

	if height <= tip.height {
		return false
	}
	tip.height, tip.hash = height, hash
	return true
}

func (tip *ChainTip) Snapshot() (uint64, [32]byte) {
	tip.mu.Lock()
	defer tip.mu.Unlock()

	return tip.height, tip.hash
}
```

В этом примере узел принимает только блоки с большей высотой. Проверку блока и расчёт хеша выполняют до вызова `Advance`. Внутри критической секции остаются сравнение и запись двух полей. Реорганизация цепочки в примере не рассматривается.

### Операции

| Сигнатура | Что делает |
|---|---|
| `Lock()` | Повторяет попытки до захвата |
| `TryLock() bool` | Делает одну попытку без ожидания |
| `Unlock()` | Освобождает мьютекс. Вызов на свободном мьютексе вызывает панику |

### Практические правила

- Для обычного кода начните с `sync.Mutex`. Сравнивайте производительность на характерной для приложения нагрузке.
- Вынесите сетевые запросы, файловые операции и ожидание каналов за пределы критической секции.
- После успешного захвата вызовите `Unlock` ровно один раз. После неудачного `TryLock` не обращайтесь к защищённым данным.
- Передавайте мьютекс по указателю. Не копируйте его после первого использования.
- Если нужно ограничить ожидание, используйте [TimedMutex](../timed_mutex).

### Проверка

Из корня проекта запустите `go test -race -cpu=1,2,8 ./sync/spinlock_mutex`.

---

## English

`SpinlockMutex` protects short critical sections. While the lock is held, a waiting goroutine repeatedly checks its state and yields to other goroutines. Waiting still consumes CPU time.

### How acquisition works

The zero value is ready to use. A single `atomic.Bool` stores the state. A value of `false` means the mutex is free.

1. `TryLock` uses `CompareAndSwap` to change `false` to `true` atomically. Only one contender can succeed before the next `Unlock`.
2. If the first attempt fails, `Lock` checks the flag with `Load` and calls `runtime.Gosched()` while it remains set. This avoids trying to modify the busy flag on every iteration.
3. After observing `false`, the goroutine retries `TryLock`. Another contender may acquire the lock between the read and the attempt.
4. `Unlock` clears the flag with `Swap(false)`. The previous value tells it whether the mutex was already free.

There is no waiter queue. Acquisition order is unspecified, and a goroutine may starve.

### Blockchain example. Reading a consistent chain tip

A node stores the height and hash of its latest accepted block. Updating these fields separately without synchronization could expose a new height paired with an old hash. `Snapshot` reads both fields under the same lock used by `Advance`.

```go
type ChainTip struct {
	mu     SpinlockMutex
	height uint64
	hash   [32]byte
}

func (tip *ChainTip) Advance(height uint64, hash [32]byte) bool {
	tip.mu.Lock()
	defer tip.mu.Unlock()

	if height <= tip.height {
		return false
	}
	tip.height, tip.hash = height, hash
	return true
}

func (tip *ChainTip) Snapshot() (uint64, [32]byte) {
	tip.mu.Lock()
	defer tip.mu.Unlock()

	return tip.height, tip.hash
}
```

This example accepts only increasing heights and omits chain reorganizations. The caller validates the block and computes its hash before calling `Advance`, leaving just a comparison and two field updates inside the critical section.

### Operations

| Signature | Behavior |
|---|---|
| `Lock()` | Retries until it acquires the lock |
| `TryLock() bool` | Makes one immediate attempt |
| `Unlock()` | Releases the lock. Panics if the mutex is already free |

### Usage rules

- Start with `sync.Mutex` for ordinary code. Benchmark both implementations under a representative workload.
- Keep network requests, file operations and blocking channel operations outside the critical section.
- Call `Unlock` exactly once per successful acquisition. If `TryLock` fails, leave the protected data alone.
- Pass the mutex by pointer. Never copy it after first use.
- For bounded waiting, use [TimedMutex](../timed_mutex).

### Testing

Run `go test -race -cpu=1,2,8 ./sync/spinlock_mutex` from the project root.
