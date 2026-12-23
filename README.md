# PulseStream

Проект потоковой обработки

## Концепция 

Есть иммитация N IoT-датчиков, расположенных в N/3 локациях.
В каждой локации 3 датчика измеряют общую температуру и влажность окружающей среды, а также напряжение своих батарей.
Генератор непрерывно генерирует измерения и отправляет их в кафку (несколько партиций в топике).

Spark Structured Streaming читает поступающие данные из кафки и обрабатывает их батчами.
Spark работает в режиме Standalone: мастер, driver, два executor'а в отдельных контейнерах параллельно выполняют вычисления.

При расхождении показаний система выявляет подозрительный датчик на основании согласованного большинства, а при отключении датчиков продолжает получать данные от оставшихся.
Spark рассчитывает статистику температуры и влажности в скользящих окнах со сдвигом.

VictoriaMetrics сохраняет измерения и результаты потоковой обработки, а Графана визуализирует их в реальном времени.

Масштабируемость обеспечивается возможностью увеличения количества партиций кафки и вычислительных узлов Spark.

Используется докер compose.
В качестве Web UI – графана.

## Архитектура

```mermaid
flowchart LR
  G["100 зон × 3 датчика"] --> P["Python gateway"]
  P --> K["Kafka (6 партиций)"]
  K --> D["Spark Driver"]
  M["Spark Master"] --- D
  D <--> W1["Worker 1 / Executor 1"]
  D <--> W2["Worker 2 / Executor 2"]
  D --> C[(Shared checkpoint)]
  W1 --> C
  W2 --> C
  D --> V[(VictoriaMetrics)]
  V --> GF["Grafana"]
  A["FastAPI / Swagger"] --> S[(Настройки)]
  S --> P
```

Spark Standalone — встроенный cluster manager. Два worker-контейнера
(по одному executor и scheduler core каждый) вычисляют задачи в отдельных JVM.
Master выделяет ресурсы, Driver планирует задачи, получает результаты и пишет
их в VictoriaMetrics. Итого четыре Spark-контейнера: Master, Driver и два Worker.
Они работают в одной общей служебной Linux VM Docker Desktop на macOS; отдельных
UTM или Multipass VM не нужно.

- Kafka source читает JSON; Spark SQL проверяет schema и домены, вычисляет
  согласованность тройки и индивидуальные измерения.
- Запрос snapshots выводит диагностику и исходные числовые метрики.
- Запрос event_time_windows выполняет распределённую оконную агрегацию с
  `groupBy(window(event_time, "60 seconds", "10 seconds"), location_id)`,
  watermark 15 s.
- SQL-вычисления выполняются без Python UDF; драйвер на Python получает
  ограниченный объём результатов micro-batch и пишет HTTP-пакетами в VM.
- Shared checkpoint — Docker volume.
- Один брокер Kafka, один узел VictoriaMetrics, один Master/Driver.

## Запуск

### Требования

- Docker Desktop, Docker Compose v2.
- Образ Spark: Python 3.11 + OpenJDK 17 + PySpark 3.5.8.
- Свободные порты 3000 (Grafana), 8000 (API), 8080 (Master UI),
  4040 (Driver UI), 8428 (VMUI), 9092 (Kafka).
- Начальная рекомендация для двух workers: около 7.5–8 ГБ памяти Docker
  и 4 CPU с достаточной физической RAM (предпочтительно 16 ГБ).
- Первый build скачивает PySpark (~318 МБ), JVM, Kafka и Maven-зависимости;
  интернет нужен при первом запуске driver.

### Шаги

Остановите предыдущую версию PulseStream в её каталоге:
```bash
docker compose down
```

Распакуйте архив и выполните:
```bash
cd pulsestream-standalone
cp .env.example .env
docker compose build
docker compose up -d
docker compose ps -a
```

Обязательно соберите общий Spark image перед первым запуском: Master и workers
используют этот же локальный образ. Compose service spark-worker имеет scale: 2,
поэтому при обычном up запускаются два worker-контейнера. Kafka-init должен
завершиться с кодом 0. Driver разрешает Spark-Kafka Maven-зависимости при первом
старте (cache в томе spark_ivy), поэтому возможна задержка. Driver даёт
scheduler до 60 секунд на регистрацию всех ожидаемых executors; при отставании
он может продолжить работу на доступных ресурсах.

Откройте:

| URL | Назначение |
|---|---|
| http://localhost:3000/d/pulsestream-iot | Grafana, готовый дашборд |
| http://localhost:8080 | Spark Master: ALIVE workers, приложения |
| http://localhost:4040 | Spark Driver: Jobs, Stages, Executors, Structured Streaming |
| http://localhost:8000/docs | FastAPI Swagger: управление |
| http://localhost:8428/vmui/ | VictoriaMetrics |

Grafana: логин `admin`, пароль `admin` (измените в .env **до первого старта**).
Источник VictoriaMetrics и дашборд загружаются автоматически.
Оконные графики заполняются после продвижения event-time watermark.

## Ограничения ресурсов

| Сервис | Ограничение памяти контейнера | CPU quota |
|---|---:|---:|
| Spark Master (heap 256 MiB) | 512 MiB | 0.5 |
| Spark Driver (heap 768 MiB) | 1600 MiB | 1.0 |
| Spark Worker 1 (daemon 256 MiB + executor 512 MiB) | 1280 MiB | 0.75 |
| Spark Worker 2 (daemon 256 MiB + executor 512 MiB) | 1280 MiB | 0.75 |
| Kafka (heap 512 MiB) | 1024 MiB | 1.0 |
| VictoriaMetrics | 512 MiB | 0.5 |
| Grafana | 384 MiB | 0.5 |
| Producer | 160 MiB | 0.25 |
| FastAPI | 192 MiB | 0.25 |
| Kafka-init (временно при запуске) | 192 MiB | 0.25 |

Проверяйте фактическое потребление:
```bash
docker stats --no-stream
docker compose ps -a
```

## Данные и резервирование

Все координаты условные, устройства физически не существуют.
`loc-001 … loc-100`, идентификаторы вида `loc-001-s1`, `loc-001-s2`, `loc-001-s3`.
Каждый датчик имеет независимую погрешность и батарею. Состояние среды общее
для трёх датчиков в одном снимке, а между зонами различается.
По умолчанию gateway отправляет один снимок каждые 0.10 с:
около 10 снимков/с или 30 индивидуальных измерений/с при всех включённых датчиках
(без учёта накладных расходов), цикл опроса 100 зон — примерно 10 с.

Пример Kafka value:
```json
{
  "location_id":"loc-001",
  "timestamp":"2026-01-01T12:00:00.000+00:00",
  "temperature_threshold":28.0,
  "paused":false,
  "sensors":[
    {"device_id":"loc-001-s1","enabled":true,"fault":false},
    {"device_id":"loc-001-s2","enabled":true,"fault":false},
    {"device_id":"loc-001-s3","enabled":true,"fault":false}
  ],
  "readings":[
    {"device_id":"loc-001-s1","temperature":20.1,"humidity":45.3,"voltage":4.05},
    {"device_id":"loc-001-s2","temperature":20.0,"humidity":45.1,"voltage":3.55},
    {"device_id":"loc-001-s3","temperature":25.0,"humidity":60.0,"voltage":3.8}
  ]
}
```
Шлюз синхронно моделирует измерения и собирает снимок; не заявляется, что Kafka
соединяет независимые сетевые сообщения физических устройств. Здесь снимок содержит 0–3 измерения и позволяет однозначно определить отсутствующие устройства.

Spark сравнивает пары по температуре (≤1.5 °C) и влажности (≤5 п.п.).
Обе разницы должны быть в пределах порогов.

| Код | Статус | Агрегат |
|---:|---|---|
| 0 | Нет данных | 0 активных; агрегат отсутствует |
| 1 | Норма | 3 попарно согласованных; среднее трёх |
| 2 | Режим пониженной надежности | 1 активный или 2 согласованных; их среднее |
| 3 | Расхождение | Нет единственной согласованной пары / два несовместимых измерения; агрегат отсутствует |
| 5 | Большинство | Ровно одна согласованная пара из трёх; её среднее, третий подозрителен |

Если среди трёх измерений есть две допустимые пары, но крайние значения
не согласуются, выбирается расхождение, а не произвольное большинство.
Голосование не гарантирует обнаружения общего отказа всех датчиков
или двух согласованно ошибочных датчиков. Батареи не участвуют в голосовании.

Отключённый датчик не генерирует измерения; другие продолжают опрашиваться.
Когда все три выключены, gateway отправляет пустой контрольный снимок (offline).
Пауза останавливает измерения, а не контрольные пакеты. Временные отметки хранятся в UTC; Grafana использует часовой пояс браузера. Перезапуск симулятора
сбрасывает состояние моделируемых батарей.

### Демонстрация (при запущенном конвейере)

Дождитесь состояния «Норма» loc-001 и выполняйте команды **по одной**,
с ожиданием следующего обработанного снимка.

1. Симуляция сбоя одного датчика (+5°C и +15 п.п.):
```bash
curl -fsS -X POST http://localhost:8000/api/control/sensors/loc-001-s1 \
  -H 'Content-Type: application/json' -d '{"fault":true}'
```
В Grafana статус «Большинство (2/3)»; sensor-s1 подозрителен, сводное
значение вычисляется по s2 и s3.

2. Отключите первый и второй датчики:
```bash
curl -fsS -X POST http://localhost:8000/api/control/sensors/loc-001-s1 \
  -H 'Content-Type: application/json' -d '{"enabled":false,"fault":false}'
curl -fsS -X POST http://localhost:8000/api/control/sensors/loc-001-s2 \
  -H 'Content-Type: application/json' -d '{"enabled":false}'
```
Зона находится в резерве; s3 продолжает передавать показания.

3. Восстановите:
```bash
for i in 1 2; do
  curl -fsS -X POST "http://localhost:8000/api/control/sensors/loc-001-s$i" \
    -H 'Content-Type: application/json' -d '{"enabled":true,"fault":false}'
done
```


### Отключение одного worker

При работающем конвейере:
```bash
worker=$(docker compose ps -q spark-worker | head -n 1)
docker stop "$worker"
```
Проверьте Spark UI и Grafana. Spark обнаруживает потерю executor, повторяет
неуспешные tasks (в пределах retry policy), восстанавливает state partitions
из общего checkpoint и продолжает работу на оставшемся executor, если его
ресурсов достаточно. В это время возможны задержки и временное отсутствие
свежих данных; бесшовность и нулевой downtime не заявляются.
Kafka сохраняет входные сообщения. Восстановите контейнер:
```bash
docker start "$worker"
```
Дождитесь второго активного executor. Не удаляйте checkpoint и Kafka volumes.

### Добавление третьего worker

При достаточных ресурсах Mac измените SPARK_TOTAL_CORES=3 в .env и выполните:
```bash
docker compose up -d --scale spark-worker=3 --force-recreate spark-driver
```
Три worker могут выполнять три задачи параллельно. Драйвер пересоздаётся
и продолжает с checkpoint. Чтобы вернуться к двум, установите SPARK_TOTAL_CORES=2
и повторите с --scale spark-worker=2. Не меняйте SPARK_SHUFFLE_PARTITIONS
после создания checkpoint.

## Семантика окон, метрики, гарантии

- 60 s окно, 10 s slide: один достоверный снимок входит в шесть пересекающихся
  окон (это не шесть разных событий).
- Watermark от максимального наблюдённого event-time минус 15 s ограничивает
  состояние окна и допустимое опоздание. В append mode результат публикуется
  после закрытия окна; при остановке входа watermark может не продвигаться.
- `iot_window_temperature_avg_celsius`, `..._min_celsius`,
  `..._max_celsius`, `iot_window_humidity_avg_percent`,
  `iot_window_valid_count`, `iot_window_snapshot_count` — выполняются именно
  Spark и timestamp результата равен **концу окна**. Не путать с 1-минутными
  графанными счётчиками и запросами count_over_time.
- Исходные метрики: `iot_temperature_celsius`, `iot_humidity_percent`,
  `iot_battery_voltage_volts`, `iot_alert`, `iot_event_timestamp_seconds`.
  Метки location_id и device_id, батарея сохраняется отдельно для каждого.
- Метрики зон: `iot_location_status`, `iot_location_active_sensors`,
  `iot_location_accepted_sensors`, `iot_location_temperature_celsius`,
  `iot_location_humidity_percent`, `iot_location_temperature_delta_celsius`,
  `iot_location_humidity_delta_percent`. При спорном результате значение
  температуры/влажности отсутствует. Grafana фильтрует старые агрегаты по статусу.
- `iot_sensor_active`, `iot_sensor_enabled`, `iot_sensor_simulated_fault`,
  `iot_sensor_suspect`. Индивидуальная аномалия iot_alert: температура выше
  порога, влажность ≥90%, батарея <3.3 В.
- Kafka source Structured Streaming сохраняет offsets в checkpoint,
  не использует фиксацию offset обычного consumer group. `startingOffsets=earliest`
  применяется только при первоначальном запуске без checkpoint.
- Выход в VM через foreachBatch имеет at-least-once семантику. При повторе батча
  одинаковые series labels + timestamp дедуплицируются в VM с интервалом 1 мс.
  Запись двух запросов не транзакционная; exactly-once для VM не заявляется.
  Источник не осуществляет дополнительный dedup дубликатов с разными Kafka offsets.
- `failOnDataLoss=true` — если Kafka удалила необходимые offsets, Spark
  сигнализирует об ошибке, не пропускает их молча. Retention и checkpoint
  должны обеспечивать достаточный запас на отставание.
- VM retention 7 дней. Не удаляйте checkpoint при обычном перезапуске.
- Spark SQL обработка параллельна (распределена по workers в кластере); драйвер собирает небольшие
  micro-batches (лимит offsets 600, maxResultSize 96m) и пишет HTTP sink
  порциями; масштабирование дальше требует распределённого sink.
- Сервис управления REST API слушает localhost; не выставляйте без auth наружу.



```bash
docker compose down                 # сохраняет данные
docker compose down -v              # ВНИМАНИЕ: удаляет все тома нового проекта
```
Для Local fallback используйте -f compose.local.yml.
Для обычного перезапуска driver: `docker compose restart spark-driver`.