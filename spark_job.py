"""Одно приложение Spark, два потоковых запроса."""


import os
from pyspark.sql import SparkSession
from app.config import KAFKA_BOOTSTRAP_SERVERS,KAFKA_RAW_TOPIC

# Функции парсинга, согласования датчиков и оконной агрегации
from app.spark_logic import parse_snapshots,consensus,windows

# Функции записи обработанных данных в VictoriaMetrics
from app.sink import snapshots_sink,windows_sink


def main():

    # Создание сессии Spark 
    spark=(SparkSession.builder.appName("PulseStream")
           .config("spark.sql.session.timeZone","UTC")

           # Количество партиций при перераспределении данных (Shuffle)
           .config("spark.sql.shuffle.partitions",
                   os.getenv("SPARK_SHUFFLE_PARTITIONS","4"))
           # Отключение адаптивной оптимизации плана вычислений
           .config("spark.sql.adaptive.enabled","false")
           .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    # Создание потокового DataFrame на основе сообщений Kafka
    kafka=(spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers",KAFKA_BOOTSTRAP_SERVERS)
           .option("subscribe",KAFKA_RAW_TOPIC)
           .option("startingOffsets","earliest")
           .option("failOnDataLoss","true")
           # Максимальное количество Kafka-сообщений за один микробатч
           # По умолчанию 600 сообщений суммарно по всем партициям
           .option("maxOffsetsPerTrigger",
                   os.getenv("SPARK_MAX_OFFSETS","600"))
           .load())

    # parse_snapshots — разбор JSON и валидация входных данных
    # consensus — сравнение датчиков и вычисление согласованных показаний
    # План вычислений
    data=consensus(parse_snapshots(kafka))

    path=os.getenv("CHECKPOINT_DIR","/checkpoints")

    interval=os.getenv("SPARK_TRIGGER","10 seconds")

    window_interval=os.getenv("SPARK_WINDOW_TRIGGER","20 seconds")

    # Объявление переменных для двух потоковых запросов
    q1=None; q2=None

    try:

        # ПЕРВЫЙ ПОТОКОВЫЙ ЗАПРОС
        # Обработка текущих снимков локаций
        q1=(data.writeStream.queryName("snapshots")

            # Отдельный checkpoint первого запроса
            .option("checkpointLocation",path+"/snapshots")

            # Запуск микробатчей с интервалом 10 секунд
            .trigger(processingTime=interval)

            # Запись только новых результирующих строк
            .outputMode("append")

            # Передача результатов каждого микробатча
            # функции snapshots_sink для записи в VictoriaMetrics
            # start() асинхронно запускает потоковую обработку
            .foreachBatch(snapshots_sink).start())

        # ВТОРОЙ ПОТОКОВЫЙ ЗАПРОС
        # windows(data) формирует план оконной агрегации:
        # окно 60 секунд, сдвиг 10 секунд, watermark 15 секунд
        q2=(windows(data).writeStream.queryName("event_time_windows")

            # Независимый checkpoint оконного запроса
            # Содержит offsets и состояние временных окон
            .option("checkpointLocation",path+"/windows")

            # Запуск микробатчей с интервалом 20 секунд
            .trigger(processingTime=window_interval)

            # Запись окончательных результатов завершённых окон
            .outputMode("append")

            # Передача результатов оконной агрегации
            # функции windows_sink для записи в VictoriaMetrics
            .foreachBatch(windows_sink).start())

        # Блокировка основного потока программы до завершения
        # хотя бы одного потокового запроса.
        # При ошибке запроса метод может сам выбросить исключение.
        spark.streams.awaitAnyTermination()

    finally:
        spark.stop()


if __name__=="__main__":
    main()