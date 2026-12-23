"""Детерминированное преобразование данных во временные ряды
и отправка ограниченных по размеру HTTP-пакетов на Spark Driver."""


import json
from datetime import timezone
from .vm import VictoriaMetrics


# Преобразование объекта datetime в Unix timestamp
# с точностью до миллисекунд
def millis(dt):
    return (
        int(dt.replace(tzinfo=timezone.utc).timestamp()*1000)
        if dt.tzinfo is None
        else int(dt.timestamp()*1000)
    )


# Формирование одной строки метрики в формате Prometheus
#
# name   — название метрики;
# labels — словарь меток временного ряда;
# value  — числовое значение метрики;
# stamp  — временная метка в миллисекундах.
def sample(name,labels,value,stamp):

    # Если значение отсутствует, не записываем метрику.
    if value is None:
        return ""

    # Преобразуем словарь меток в текстовую строку.
   
    tag=",".join(
        f"{key}={json.dumps(val)}"
        for key,val in labels.items()
    )

    # Если метки присутствуют, добавляем их в фигурных скобках.
    # Иначе записываем метрику без меток.

    return (
        f"{name}{{{tag}}} {value} {stamp}\n"
        if tag
        else f"{name} {value} {stamp}\n"
    )


# Преобразование обработанного снимка одной геолокации
# в набор строк метрик для VictoriaMetrics
def snapshot_lines(row):

    # Получаем временную метку снимка в миллисекундах
    stamp=millis(row["event_time"])

    # Создаём словарь меток локации
    loc={"location_id":row["location_id"]}

    # Список сформированных строк метрик
    result=[]

    # Вспомогательная функция добавления метрики.
    # По умолчанию используется метка геолокации loc.
    # Для метрик отдельных датчиков передаётся расширенный
    # словарь меток с device_id.
    def add(name,value,labels=loc):
        result.append(
            sample(name,labels,value,stamp)
        )

    # Информационная метрика существования локации.
    # Всегда имеет значение 1.
    # Может использоваться для получения списка локаций.
    add("iot_location_info",1)

    # Время формирования снимка локации в секундах.
    # Значение метрики используется для проверки свежести данных.
    add("iot_location_event_timestamp_seconds",stamp/1000)

    # Статус геолокации:
    # 0 — нет активных датчиков;
    # 1 — все три датчика согласованы;
    # 2 — сниженная надежность;
    # 3 — неразрешимое расхождение;
    # 5 — согласованное большинство.
    add("iot_location_status",row["status"])

    # Количество датчиков, передавших измерения
    add("iot_location_active_sensors",row["n"])

    # Количество датчиков, измерения которых
    # были приняты алгоритмом согласования
    add("iot_location_accepted_sensors",row["accepted_count"])

    # Состояние генератора:
    # True преобразуется в 1 — генератор на паузе;
    # False преобразуется в 0 — генератор работает.
    add("iot_producer_paused",int(row["paused"]))

    # Преобразуем результаты согласования и вычисления
    # расхождений в отдельные метрики геолокации.
    #
    # key — название поля в результирующем словаре Spark;
    # metric — название временного ряда VictoriaMetrics.
    for key,metric in (

        # Согласованная температура геолокации
        ("temperature","iot_location_temperature_celsius"),

        # Согласованная влажность геолокации
        ("humidity","iot_location_humidity_percent"),

        # Максимальная разница температур активных датчиков
        ("temperature_delta","iot_location_temperature_delta_celsius"),

        # Максимальная разница влажности активных датчиков
        ("humidity_delta","iot_location_humidity_delta_percent")
    ):

        # Добавляем соответствующую метрику.
        # Если значение равно None, функция sample()
        # вернёт пустую строку.
        add(metric,row[key])

    # Создаём словарь измерений датчиков.
    # Ключ — идентификатор датчика.
    # Значение — структура его измерения.
    readings={
        r["device_id"]:r
        for r in row["readings"]
    }

    # Создаём множество идентификаторов датчиков,
    # принятых алгоритмом согласования.
    accepted={
        r["device_id"]
        for r in row["accepted"]
    }

    # Перебираем состояния всех трёх датчиков геолокации,
    # включая отключённые и не передавшие измерения.
    for state in row["sensors"]:

        # Получаем уникальный идентификатор датчика
        d=state["device_id"]

        # Создаём словарь меток отдельного датчика.
        labels={
            **loc,
            "device_id":d
        }

        # Получаем измерение данного датчика.
        r=readings.get(d)

        # Признак наличия текущего измерения:
        # 1 — датчик активен;
        # 0 — датчик не передал измерение.
        add(
            "iot_sensor_active",
            int(r is not None),
            labels
        )

        # Признак включения датчика согласно настройкам:
        # 1 — включён;
        # 0 — отключён.
        add(
            "iot_sensor_enabled",
            int(state["enabled"]),
            labels
        )

        # Признак искусственно установленной неисправности:
        # 1 — неисправность имитируется;
        # 0 — неисправность не имитируется.
        add(
            "iot_sensor_simulated_fault",
            int(state["fault"]),
            labels
        )

        # Признак подозрительного датчика,
        # обнаруженного алгоритмом согласования.
        
        # Метрика равна 1, если одновременно:
        # 1. Статус геолокации равен 5;
        # 2. Датчик передал измерение;
        # 3. Датчик не входит в согласованную пару.
        
        # Во всех остальных случаях метрика равна 0.
        add(
            "iot_sensor_suspect",
            int(
                row["status"]==5
                and r is not None
                and d not in accepted
            ),
            labels
        )

        # Если датчик не передал измерение,
        # не записываем температуру, влажность,
        # напряжение батареи и другие метрики измерения.
        
        if r is None:
            continue

        # Проверяем превышение установленных порогов.
        
        # Предупреждение создаётся, если:
        # температура выше установленного порога,
        # ИЛИ влажность равна или превышает 90%,
        # ИЛИ напряжение батареи ниже 3.3 В.
        alarm=(
            r["temperature"]>row["temperature_threshold"]
            or r["humidity"]>=90
            or r["voltage"]<3.3
        )

        # Записываем исходные измерения отдельного датчика.
        # Записываются в том числе показания подозрительных
        # датчиков, исключённых алгоритмом согласования.
        for key,metric in (

            # Температура датчика
            ("temperature","iot_temperature_celsius"),

            # Влажность датчика
            ("humidity","iot_humidity_percent"),

            # Напряжение батареи датчика
            ("voltage","iot_battery_voltage_volts")
        ):

            # Формируем соответствующую метрику
            # с метками геолокации и датчика
            add(metric,r[key],labels)

        # Записываем температурный порог,
        # применённый к измерению данного датчика.
        add(
            "iot_temperature_threshold_celsius",
            row["temperature_threshold"],
            labels
        )

        # Записываем признак порогового предупреждения:
        # 1 — хотя бы один порог нарушен;
        # 0 — все показатели находятся в пределах порогов.
        add(
            "iot_alert",
            int(alarm),
            labels
        )

        # Записываем время получения измерения
        # отдельного датчика в секундах.
        # Используется для проверки актуальности измерений.
        add(
            "iot_event_timestamp_seconds",
            stamp/1000,
            labels
        )

    # Объединяем все сформированные строки метрик
    # в одну текстовую строку для отправки в VictoriaMetrics.
    return "".join(result)


# Преобразование результатов оконной агрегации
# в формат временных рядов VictoriaMetrics
def window_lines(row):

    # Временной меткой результатов оконной агрегации
    # является время окончания вычислительного окна.
   
    stamp=millis(row["window"]["end"])

    # Оконная статистика рассчитывается для геолокации,
    # поэтому используется только метка location_id.
    labels={"location_id":row["location_id"]}

    # Словарь соответствий между полями результирующего
    # DataFrame и названиями метрик VictoriaMetrics.
    metrics={

        # Средняя согласованная температура за окно
        "temperature_avg":"iot_window_temperature_avg_celsius",

        # Минимальная согласованная температура за окно
        "temperature_min":"iot_window_temperature_min_celsius",

        # Максимальная согласованная температура за окно
        "temperature_max":"iot_window_temperature_max_celsius",

        # Средняя согласованная влажность за окно
        "humidity_avg":"iot_window_humidity_avg_percent",

        # Количество снимков с согласованным значением температуры
        "valid_count":"iot_window_valid_count",

        # Общее количество снимков в окне
        "snapshot_count":"iot_window_snapshot_count"
    }

    # Для каждой оконной метрики вызываем sample(),
    # передавая имя метрики, метки, значение и время окончания окна. Объединяем строки.
    return "".join(
        sample(metric,labels,row[key],stamp)
        for key,metric in metrics.items()
    )


# Запись результатов одного микробатча в VictoriaMetrics.
#
# batch — DataFrame результатов текущего микробатча;
# batch_id — идентификатор микробатча, переданный Spark;
# encode — функция преобразования строки DataFrame в метрики.
def write_batch(batch,batch_id,encode):

    # Создаём HTTP-клиент для взаимодействия с VictoriaMetrics
    db=VictoriaMetrics()

    try:

        # Операция collect() запускает вычисления DataFrame
        # на Executors и собирает результирующие строки на Driver.
        #
        # Партиции обрабатываются параллельно в пределах
        # доступного количества вычислительных слотов.
        #
        # Объём входных микробатчей Kafka ограничен.
        #
        # Для корректной работы запросов с состоянием,
        # таких как оконная агрегация, необходимо обработать
        # весь результирующий микробатч.

        # Список строк метрик текущего HTTP-пакета
        lines=[]

        # Текущий суммарный размер строк в символах
        size=0

        # Собираем результаты вычислений Executors на Driver
        # и последовательно обрабатываем каждую строку
        for row in batch.collect():

            # Преобразуем Spark Row в Python-словарь.
            
            # recursive=True означает, что вложенные структуры
            # Row также преобразуются в словари.
            
            # Затем передаём словарь функции encode:
            # snapshot_lines() или window_lines(),
            # в зависимости от типа потокового запроса.
            chunk=encode(
                row.asDict(recursive=True)
            )

            # Добавляем сформированные метрики
            # в текущий HTTP-пакет.
            lines.append(chunk)

            # Увеличиваем размер пакета
            size+=len(chunk)

            # Если размер текстового пакета достиг примерно 256 КиБ,
            # отправляем накопленные данные в VictoriaMetrics.
            
            if size>=256*1024:

                # Объединяем метрики в одну строку
                # и отправляем HTTP POST-запрос
                db.write_text("".join(lines))

                # Очищаем список после успешной отправки
                lines=[]

                # Обнуляем счётчик размера пакета
                size=0

        # После завершения обработки всех строк
        # отправляем остаток данных,
        # который не достиг порога в 256 КиБ.
    
        # Если список пуст, метод write_text()
        # не будет выполнять HTTP-запрос.
        db.write_text("".join(lines))

    finally:
        db.close()


# Callback для первого потокового запроса snapshots
# Spark вызывает эту функцию для каждого микробатча
# текущих снимков локаций через foreachBatch().
def snapshots_sink(batch,batch_id):
    # Записываем обработанные снимки геолокаций,
    # используя функцию преобразования snapshot_lines.
    write_batch(
        batch,
        batch_id,
        snapshot_lines
    )


# Callback для второго потокового запроса event_time_windows.
# Spark вызывает эту функцию для каждого микробатча
# результатов оконной агрегации через foreachBatch().
def windows_sink(batch,batch_id):
    # Записываем результаты оконной агрегации,
    # используя функцию преобразования window_lines.
    write_batch(
        batch,
        batch_id,
        window_lines
    )