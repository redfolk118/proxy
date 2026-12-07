# Кэширующий HTTP-прокси

## Модули

```mermaid
flowchart LR
    Client["HTTP-клиент"] --> Main["main.c · приём соединений"]
    Config["config.c · параметры запуска"] --> Main
    Main --> Session["session.c · клиентские сессии"]
    Main --> Pool["tpool.c · очередь загрузок"]
    Main --> Cache["cache.c · записи, буферы и GC"]
    Session --> HTTP["http.c · разбор и сборка HTTP"]
    Session --> Pool
    Session -->|чтение ответа| Cache
    Cache -->|уведомления eventfd| Session
    Session -->|запись в сокет| Client
    Pool --> Fetch["fetch.c · загрузка ответа"]
    Fetch -->|заголовки и тело| Cache
    Fetch --> HTTP
    Fetch --> Upstream["upstream.c · обмен с сервером"]
    Upstream --> HTTP
    Upstream --> Net["net.c · сокеты, DNS и тайм-ауты"]
    Main --> Net
    Net <-->|TCP| Origin["Целевой HTTP-сервер"]
```

## Потоки и очереди

```mermaid
flowchart TD
    Accept["Главный поток · accept4"] -->|round robin| Pending["Очереди новых сессий · общий лимит backlog"]
    Pending --> ClientPool["Клиентские потоки · poll по нескольким сокетам"]
    ClientPool -->|новая загрузка| FIFO["Серверная FIFO · отдельный лимит backlog"]
    FIFO --> ServerPool["Серверные потоки · одна загрузка на поток"]
    ServerPool --> Store["Запись кеша или потоковый буфер"]
    Store -->|eventfd рабочего потока| ClientPool
    Store -->|запрос GC или запись к освобождению| Manager["Отдельный поток GC"]
```

## Cache Hit, Cache Miss и присоединение к загрузке

```mermaid
sequenceDiagram
    participant U as Клиент 1
    participant V as Клиент 2
    participant S as Клиентские сессии
    participant C as Кеш
    participant F as Серверный пул
    participant O as Целевой сервер
    U->>S: GET
    S->>C: Найти запись и зарегистрировать читателя
    alt Cache Hit · готовая запись с действующим TTL
        C-->>S: Заголовки и блоки тела
        S-->>U: Ответ из памяти
    else Cache Miss · записи нет
        C-->>S: Создана запись E_LOADING
        S->>F: Поставить fetch_task в очередь
        F->>O: GET по HTTP/1.0
        opt Клиент 2 приходит, пока доступно начало ответа
            V->>S: GET с тем же ключом
            S->>C: Присоединить второго читателя
        end
        O-->>F: Статус и заголовки
        F->>C: Опубликовать заголовки
        C-->>S: Разбудить рабочие потоки через eventfd
        loop По мере получения тела
            O-->>F: Порция байтов
            F->>C: Добавить байты и уведомить читателей
            S->>C: Прочитать порцию по позиции сессии
            S-->>U: Отправить доступные данные
            opt У записи есть второй читатель
                S-->>V: Отправить данные с его позиции
            end
        end
        F->>C: Завершить запись
    end
```

## Состояния записи кеша

```mermaid
stateDiagram-v2
    [*] --> Loading
    state "E_LOADING · заголовки и тело публикуются по мере поступления" as Loading
    state "E_READY · доступен в таблице и LRU" as Cached
    state "E_READY · только текущие читатели" as Streamed
    state "E_FAILED · ключ снят с индекса" as Failed
    state "Вне индекса · освобождение после последней ссылки" as Retired
    Loading --> Cached: Успех в MODE_CACHE
    Loading --> Streamed: Успех в MODE_STREAM
    Loading --> Failed: Ошибка загрузки
    Cached --> Retired: TTL или вытеснение
    Streamed --> Retired
    Failed --> Retired
    Retired --> [*]: GC освобождает память
```

## Ключ кеша

```mermaid
flowchart LR
    URL["Входной URL<br/>http://EXAMPLE.org:80?lang=ru"] --> Host["Хост в нижнем регистре<br/>Порт 80 опускается"]
    URL --> Path["Путь с исходной query string<br/>Пустой путь заменяется на /"]
    Host --> Key["Ключ кеша<br/>http://example.org/?lang=ru"]
    Path --> Key
```

## Сборщик мусора (GC)

```mermaid
flowchart TD
    Wake["Запрос резерва, порог заполнения или записи к освобождению"] --> Check{"Запрошен проход GC?"}
    Check -->|Да| Expire["Снять просроченные записи с индекса"]
    Expire --> Grow["При нехватке под запрос удвоить ёмкость до cache-max-size"]
    Grow --> Evict["Идти от хвоста LRU и вытеснять записи без ссылок"]
    Check -->|Нет| Batch["Забрать очередь записей к освобождению"]
    Evict --> Batch
    Batch --> Free["Освободить память вне мьютекса кеша"]
    Free --> Signal["Обновить счётчики и разбудить ожидающих"]
```

## Зависимости

```mermaid
flowchart LR
    Proxy["HTTP-прокси на GNU C11"] --> Threads["POSIX Threads<br/>pthread_create, pthread_join, мьютексы и условные переменные"]
    Proxy --> Network["Сокеты и DNS<br/>socket, connect, recv, send, getaddrinfo"]
    Proxy --> Linux["Linux API<br/>accept4 и eventfd"]
    Proxy --> Library["libc и C11<br/>getopt_long, tmpfile, clock_gettime, stdatomic.h"]
    Proxy --> Parser["Собственный HTTP-парсер<br/>Сторонних библиотек нет"]
```
