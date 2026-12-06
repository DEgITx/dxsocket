# Socket.io в Talkvio — что используется и что нужно заменить

Документ для переписывания транспорта: какое API Socket.io реально используют
бэкенд и клиенты, на какие свойства протокола опирается код и где проходят швы
для замены.

## 1. Проект в двух словах

Talkvio — форум/соцсеть (как Reddit или Pikabu). Монорепозиторий:

| Подпроект | Что это | Как говорит с сервером |
|---|---|---|
| `talkvio/` | Node.js + Express бэкенд, MySQL, Redis, Manticore | **Socket.io-сервер** `socket.io@^4.8.1` |
| `talkvio-ui/` | React 18 SPA | `socket.io-client@^4.8.1` |
| `talkvio-ios/` | WKWebView-обёртка над сайтом | через web-клиент (своего сокета нет) |
| `talkvio-android/` | WebView + фоновый сервис уведомлений | WebView через web-клиент + **свой** `io.socket:socket.io-client:2.1.0` (Java) |
| `talkvio-desktop/` | Qt 6 трей-клиент + ленивое WebView-окно | WebView через web-клиент + **своя** реализация протокола Engine.IO v4 / Socket.IO v4 поверх `QWebSocket` |
| `talkvio-cdn/` | nginx edge-прокси + CDN | проксирует `/socket.io/` |

**Почти весь обмен фронтенда с бэкендом идёт через Socket.io, а не через REST.**
По HTTP открыты только эндпоинты с `public: true` (`POST /api/<name>`, сейчас их
2), вебхуки Stripe и NOWPayments, файлы и sitemap.

Значит, замена библиотеки должна сохранить совместимость с **тремя клиентскими
реализациями** (JS, Java, C++/Qt), а не только с браузером.

## 2. Модель обмена (что надо воспроизвести)

Сокет используется для двух вещей:

1. **RPC (запрос/ответ).** Имя события = имя эндпоинта = имя файла в
   `talkvio/api/*.js` (91 файл). Клиент шлёт `emit(name, params, ack)`,
   сервер отвечает через ack-callback. Ответ — JSON
   (`{ success, ... }` / `{ error, errorDesc }`).
2. **Push (сервер → клиент).** Сервер шлёт события по комнатам: всем, одному
   пользователю, группе пользователей, текущему сокету, с фильтром по платформе.

Свойства протокола, на которые опирается код. Новая библиотека должна дать
каждое из них или явную замену:

| # | Свойство | Где используется |
|---|---|---|
| P1 | Именованные события с одним JSON-аргументом | везде |
| P2 | **Ack** (ответ на конкретный emit), в том числе emit **без** ack (тогда сервер не отвечает) | RPC, `talkvio`, `readNotification` |
| P3 | **Таймаут ack** (`socket.timeout(ms).emit` → `(err, resp)`) | `TALKVIOAPI` с `options.timeout`, chunk-режим |
| P4 | **Бинарные данные** внутри payload (`Uint8Array` → `Buffer`) | chunk-режим загрузки (`params.chunk`) |
| P5 | **Комнаты**: `join`, `to(...rooms)`, `except(room)`, ключи — строки | `send.js`, `joinRoom` |
| P6 | **Восстановление состояния** после короткого разрыва (`connectionStateRecovery`, 2 мин): тот же `socket.id`, те же комнаты, досылка пропущенных пакетов, флаг `recovered` | `index.js`, `App.js` (web-клиент не перелогинивается после разрыва, см. §7) |
| P7 | **Буфер исходящих** на клиенте: `emit` до установки соединения ставится в очередь и уходит после `connect` | web: `TALKVIOAPI("talkvio")` и `loginToken` вызываются при старте, до коннекта |
| P8 | Авто-реконнект, heartbeat (ping/pong) | все клиенты |
| P9 | Fallback на long-polling, если WebSocket недоступен | web (транспорт не зафиксирован) |
| P10 | `maxHttpBufferSize` = 10 МБ на одно сообщение | `index.js` |
| P11 | IP клиента из handshake (`x-forwarded-for` / `address`) | `index.js` |

## 3. Бэкенд (`talkvio/`)

Весь Socket.io сосредоточен в **двух файлах**: `index.js` (сервер и обработчик
подключения) и `send.js` (рассылка). Эндпоинты `api/*.js` сокета не видят:
им передаются абстракции `send(...)` и `joinRoom(room)`.

### Используемое API

| API Socket.io | Где | Зачем |
|---|---|---|
| `new Server(httpServer, { maxHttpBufferSize: 10MB, connectionStateRecovery: { maxDisconnectionDuration: 120000 } })` | `index.js:11` | сервер на том же HTTP-сервере, что Express (порт 9989), путь по умолчанию `/socket.io` |
| `io.on("connection", socket => …)` | `index.js:505` | на каждое подключение создаётся `sessionStorage = {}` и `chunks = {}` в замыкании |
| `socket.recovered` | `index.js:511` | только логирование |
| `socket.handshake.headers["x-forwarded-for"]`, `socket.handshake.address` | `index.js:507, 686` | IP клиента |
| `socket.conn.transport.name` | `index.js:515, 525, 693` | логирование (websocket/polling) |
| `socket.id` | `index.js` | логирование |
| `socket.on(apiPoint, async (params, callback) => …)` | `index.js:538` | регистрирует **каждый** эндпоинт из `api` как событие; ответ — `callback(ret)`; `callback` может отсутствовать |
| `socket.join(String(room))` | `index.js:673` | реализация `joinRoom` (ключ **всегда строка**) |
| `socket.on("disconnect")` | `index.js:684` | логирование |
| `socket.emit("talkvio", {})` | `index.js:704` | «соединение готово» при каждом подключении. На него завязан Android |
| `io.emit` / `io.except(room).emit` / `io.to(...rooms).emit` (цепочки `.except().to()`) | `send.js:62–99` | глобальная рассылка |
| `socket.emit(event, data)` | `send.js:121, 133` | `to: "socket"` и `to: "me"` для незалогиненного |

Не используются: namespaces (только `/`), middleware `io.use`, `socket.leave`,
`socket.rooms`, `fetchSockets`, `serverSideEmit`, Redis-adapter, `volatile`,
`compress`, `broadcast`, ack в направлении сервер → клиент.

### Комнаты

| Комната | Кто вступает | Где |
|---|---|---|
| `"<userid>"` | сокет после логина | `api/login.js`, `api/loginToken.js`, `socialAuth.js` (`createSession`) |
| `client:web` / `client:android` / `client:desktop` / `client:ios` | на handshake `talkvio` по `params.client` | `api/talkvio.js` через `clientRoomFor()` |
| `system` | только android и desktop | `api/talkvio.js` |

Логика `send(message, data, { to, clients })` (подробно в
[docs/api-communication.md](docs/api-communication.md#broadcasting-real-time-events-from-backend)):

- `clients` не задан → `io.except("system")`, то есть всем, кроме android и desktop;
- `clients: ["all"]` → `io`;
- `clients: ["ui","android",…]` → `io.to("client:web","client:android",…)`;
- `to: <id>` / `to: [ids]` → дополнительно `.to("<id>", …)`;
- `to: "me"` → комната `"<userid>"` текущего пользователя (или текущий сокет);
- `to: "socket"` → `socket.emit` (без комнат и фильтров).

Важно: при цепочке `io.to("client:android").to("42")` Socket.io берёт
**объединение** комнат, а не пересечение. Новая реализация должна повторить
именно это поведение (или сознательно его исправить и проверить потребителей).

### Chunk-режим (бинарные данные)

`index.js:538–630`. Клиент шлёт то же событие несколько раз с payload
`{ chunkMode, chunkId, chunkIndex, chunkSize, chunkEachSize, chunk: <binary> }`.
Сервер собирает `Buffer`, на каждый кусок отвечает пустым ack, потом получает
финальный emit `{ chunkMode, chunkId }`, делает `JSON.parse` буфера и вызывает
эндпоинт. Буфер живёт в замыкании соединения, мусор чистится через 2 минуты.
Значит, все chunk-ы одной загрузки **должны прийти в то же соединение**.

### Межпроцессная рассылка

Redis-adapter нет: комнаты живут внутри одного процесса. Для рассылки «извне»
есть Redis-канал `talkvioSendAll` (`index.js:927`): `{ event, data, system }`
→ `send(event, data, { clients: system ? ["all"] : undefined })`.
Его использует `sendInterestingEvent.js`.

### Не через сокет

- `api.js:977`: `public: true` эндпоинты получают `send: () => {}` и `joinRoom: () => {}`.
- `tasks/aiBotResponse.js` вызывает эндпоинты напрямую с заглушкой `joinRoom`.
- Тест `send.test.js` мокает цепочку `io.to/except/emit`: при замене его нужно переписать.

## 4. Web-фронтенд (`talkvio-ui/`)

Весь Socket.io — в **`src/App.js:97–476`** (один модульный синглтон `socket`).
Остальной код работает через глобальные обёртки:

- `window.TALKVIOAPI(name, data, options)` — RPC → `Promise`;
- `window.TALKVIO_ON(event, cb, id)` / `window.TALKVIO_OFF(event, id)` — подписка на push;
- `useTalkvio` / `useTalkvioMultiple` (`src/global/UseTalkvio.js`) — React-хуки поверх `TALKVIO_ON/OFF`;
- `window.isTalkvioWebsocket()`.

Если сохранить эти сигнатуры, компоненты переписывать не нужно.

### Используемое API клиента

| API | Где | Зачем |
|---|---|---|
| `import { io } from "socket.io-client"`; `io()` без опций | `App.js:4, 97` | тот же origin, путь `/socket.io`, все опции по умолчанию (авто-реконнект, polling → websocket upgrade) |
| `socket.on("connect")` + `socket.recovered` | `App.js:100` | лог, сброс heartbeat-таймера |
| `socket.on("disconnect", reason)` | `App.js:109` | лог |
| `socket.on("connect_error")` + `socket.active` | `App.js:114` | лог, если сервер отказал |
| `socket.io.engine.on("heartbeat")` | `App.js:124` | отметка последнего ping. Свой watchdog `checkTalkvioHeartbeat()` (50 с без heartbeat → `disconnect()` + `connect()`) запускается на `visibilitychange` и перед каждым RPC |
| `socket.connected` | `App.js:130` | watchdog |
| `socket.disconnect()` / `socket.connect()` | `App.js:136–137, 273, 310` | принудительный переконнект (watchdog, сбой chunk-а) |
| `socket.emit(name, data, ack)` | `App.js:370` | обычный RPC |
| `socket.timeout(ms).emit(name, data, (err, resp) => …)` | `App.js:261, 370` | chunk-ы (11–40 с) и `options.timeout` |
| `socket.on(event, cb)` / `socket.off(event, cb)` / `socket.off(event)` | `App.js:442–470` | `TALKVIO_ON/OFF`; дедупликация по `id` хранится в `window.TALKVIO_ID_MAP` |
| `socket.io.engine.transport.name` | `App.js:161, 476` | лог и `isTalkvioWebsocket()` |

Логика поверх транспорта, которую нужно перенести как есть:

- `options.tag` / `override` / `TALKVIOAPI_CANCEL`: отмена «устаревших» ответов на стороне клиента;
- chunk-режим: адаптивный размер куска 64 КБ–4 МБ по качеству сети, 3 попытки, между попытками переконнект и 10 проверочных `ping`;
- `data.initialLanguage` добавляется в каждый запрос.

### Handshake web-клиента

- `components/shared/Translations.js:41`: `TALKVIOAPI("talkvio", { client: "web", language, version })` при монтировании и при смене языка.
- `components/shared/Login.js:95`: `TALKVIOAPI("loginToken", { userid, token, … })` → сервер делает `joinRoom(userid)`.
- Серверное событие `talkvio` web-клиент **не слушает**.

## 5. Android (`talkvio-android/`)

Java-клиент `io.socket:socket.io-client:2.1.0` (протокол Socket.IO v4).

| API | Где |
|---|---|
| `IO.socket(url)` / `IO.socket(url, new IO.Options())` (опции по умолчанию) | `TalkvioService.java:281`, `TalkvioFirebaseMessagingService.java:266` |
| `socket.open()` / `socket.close()` / `socket.connected()` | там же |
| `socket.on(name, args -> …)`, `Socket.EVENT_DISCONNECT` | `TalkvioService.java:586–750` |
| `socket.emit(name, JSONObject)` и `socket.emit(name, obj, new Ack(){…})` | `TalkvioService.java` |

Протокол Android: ждёт **серверное** событие `talkvio`, отвечает
`emit("talkvio", { client: "android", language: "en" })` без ack, затем
`loginToken` с ack. Поэтому `socket.emit("talkvio", {})` на сервере
(`index.js:704`) обязателен, пока жив этот клиент.

- Шлёт (RPC): `talkvio`, `loginToken`, `notifications`, `posts`, `readNotification`, `registerFCMToken`.
- Слушает: `talkvio`, `notification`, `readNotification`, `readAllNotifications`, `changedSettings`, `interesting`.

`TalkvioFirebaseMessagingService` открывает **короткоживущий** сокет только для
`registerFCMToken` и закрывает его через 30 с.

## 6. Desktop (`talkvio-desktop/`)

Своя минимальная реализация протокола в `src/SocketIoClient.{h,cpp}` (~300
строк): только WebSocket-транспорт
(`/socket.io/?EIO=4&transport=websocket`), кадры Engine.IO `0`/`2`/`3`/`4`,
Socket.IO `40` (connect), `42` (event, с ackId), `43` (ack). Бинарные пакеты и
namespaces не поддерживаются. Реконнект с экспоненциальной задержкой до 32 с,
свой ping-timeout.

- Handshake: на `40` сразу шлёт `talkvio` `{ client: "desktop", language }`, не дожидаясь серверного `talkvio`; затем `loginToken`.
- Шлёт: `talkvio`, `loginToken`, `notifications`, `posts`, `readNotification`, `login`, `register`.
- Слушает: `notification`, `readNotification`, `readAllNotifications`, `changedSettings`, `interesting`.
- На входящий event с ackId отвечает пустым `43<id>[]`.

Это самый простой путь миграции: при смене протокола переписывается один класс,
интерфейс `emitEvent(name, payload[, ack])` и сигнал `eventReceived` остаются.

## 7. Инфраструктура и неочевидные зависимости

- **nginx origin** `talkvio/talkvio.conf`: `location /socket.io` (prod → `:9989`, test → `:9991`) с `Upgrade`/`Connection: upgrade`.
- **nginx edge** `talkvio-cdn/talkvio-proxy.conf:56`: `location /socket.io/` с теми же заголовками. При смене пути (например `/ws`) правятся оба конфига.
- **Dev-сервер** `talkvio-ui/scripts/start.js:113–130`: явный проксинг WebSocket-upgrade для путей `/socket.io`.
- `talkvio-ui/package.json` содержит и серверный пакет `socket.io`, не только клиент.
- **`sessionStorage` живёт в замыкании `io.on("connection")`**: язык, клиент, версия, `user`. При восстановлении (P6) обработчик `connection` выполняется заново, и `sessionStorage` снова пуст, хотя комнаты восстановлены. Web-клиент после реконнекта **не** повторяет `talkvio`/`loginToken` (их вызывают только `useEffect`). Пока соединение восстанавливается в пределах 2 минут, комнаты сохраняются. После более долгого разрыва или рестарта сервера вкладка перестаёт получать адресные события до перезагрузки страницы. Это вывод из чтения кода, а не наблюдение. При замене библиотеки нужно либо сделать повторный handshake на каждый `connect`, либо хранить сессию вне сокета.

## 8. Каталог событий

### Клиент → сервер (RPC)

Любой файл `talkvio/api/<name>.js` (кроме `*.test.js`) — это событие `<name>`.
Служебные:

| Событие | Назначение |
|---|---|
| `talkvio` | handshake: `{ client, language, version? }` → комнаты `client:*` / `system` |
| `loginToken`, `login`, `loginGoogle`, `loginFacebook`, `loginVK` | авторизация → комната `"<userid>"` |
| `ping` | `{ pong: true }`: замер RTT и проверка соединения перед повтором chunk-а |
| `logNetwork` | телеметрия сети (не логируется) |

Авторизация **не** привязана к транспорту: `userid` и `token` передаются в
параметрах каждого запроса (`requireAuth`).

### Сервер → клиент (push)

| Событие | Кто шлёт | Кто слушает |
|---|---|---|
| `talkvio` | `index.js` при подключении | Android |
| `notification` | `index.js` (`sendNotification`) | web, Android, desktop |
| `readNotification`, `readAllNotifications` | `api/` | web, Android, desktop |
| `changedSettings` | `api/setSettings.js` | web, Android, desktop |
| `interesting` | `interestingFormula.js`, Redis `talkvioSendAll` | Android, desktop |
| `addPost`, `prepublishPost`, `editPost`, `deletePost`, `raisePost`, `changePostRating`, `pollUpdate`, `updateTags`, `updatePostForum`, `updateTranslations`, `fileFinished` | `api/`, `publishPost.js`, `tasks/` | web (`Posts.js`, `RecentPosts.js`) |
| `bookmark`, `collection`, `collectionItem` | `api/` | web |
| `subscription`, `subscriptionThread`, `subscriptionNotify` | `api/subscribe*.js` | web |
| `banUser`, `blockUser`, `blockTag`, `removeAccount`, `userRegistered` | `api/`, `socialAuth.js` | web |
| `wallet_transaction`, `item_order`, `item_order_update`, `stripe_subscription` | `api/`, `walletLedger.js`, `tasks/` | web (`Wallet.js`, `User.js`, `Login.js`) |
| `warning` | `api.js` (`to: "me"`) | web (`App.js`) |
| `changeKarma`, `subscriptionTag`, `subscriptionTagNotify`, `stripe_payment_action_required`, `wallet_subscription_renewed`, `wallet_subscription_canceled` | `api/`, `tasks/` | слушатель на клиентах не найден |
| `error` | эмиттер на сервере не найден | web (`App.js:1050`) |

## 9. Точки замены (швы)

| Компонент | Что переписать | Что остаётся без изменений |
|---|---|---|
| Бэкенд | `index.js:11–16` (сервер), `index.js:505–705` (connection, диспетчер RPC, chunk-и, `joinRoom`), `send.js` (`io.to/except/emit`, `socket.emit`), `send.test.js` | все `api/*.js`, `tasks/`, сигнатуры `send()` и `joinRoom()` |
| Web | `App.js:97–476` | `TALKVIOAPI`, `TALKVIO_ON/OFF`, `useTalkvio*`, все компоненты |
| Android | `TalkvioService.java` (`connectToServer`, `listenServer`, все `emit`), `TalkvioFirebaseMessagingService.java:257–312`, зависимость в `app/build.gradle:45` | парсинг JSON и логика уведомлений |
| Desktop | `SocketIoClient.{h,cpp}` | `TalkvioService.cpp` (если сохранить `emitEvent` / `eventReceived`) |
| Инфра | `talkvio.conf`, `talkvio-proxy.conf`, `scripts/start.js` (путь и upgrade) | — |

### Чек-лист совместимости для новой библиотеки

- [ ] RPC с ответом и таймаутом (P2, P3); emit без ответа не должен ломать сервер.
- [ ] Бинарные chunk-и или перенос загрузки файлов на HTTP (P4), лимит сообщения ≥ 10 МБ (P10).
- [ ] Комнаты по строковому ключу: join, multicast по нескольким комнатам с объединением, исключение комнаты (P5).
- [ ] Повторный handshake (`talkvio` + `loginToken`) на каждый реконнект **или** восстановление сессии (P6, §7).
- [ ] Очередь исходящих до подключения (P7).
- [ ] Heartbeat и авто-реконнект на всех трёх клиентах (P8); у web есть хук «heartbeat» для watchdog.
- [ ] Серверное «готово»-событие на каждое подключение, пока Android ждёт `talkvio`.
- [ ] Совместимость со старыми мобильными и desktop-сборками на руках у пользователей: либо оставить Socket.io endpoint параллельно на переходный период, либо форсить обновление.
- [ ] IP клиента из заголовков handshake (P11).
