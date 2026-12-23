import json
import logging

# Обработка системных сигналов завершения процесса
import signal

# Потокобезопасный флаг для управления состоянием программы
from threading import Event
from confluent_kafka import Producer
from .config import KAFKA_BOOTSTRAP_SERVERS,KAFKA_RAW_TOPIC,LOCATION_INTERVAL_SECONDS

# Функция чтения настроек генератора и датчиков
from .control import read_control

# Класс симулятора IoT-датчиков
from .simulator import Simulator


def main():
    logging.basicConfig(level=logging.INFO)

    # Создаём флаг остановки генератора. Изначально флаг не установлен
    stop=Event()

    # При получении SIGTERM, устанавливаем флаг остановки
    signal.signal(signal.SIGTERM,lambda *_:stop.set())
    # При получении SIGINT 
    signal.signal(signal.SIGINT,lambda *_:stop.set())

    # Создаём клиент Kafka Producer
    producer=Producer({
        "bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS,
        "acks":"all",
        # Включаем идемпотентность Producer,
        # защищающую от повторной записи сообщений
        # при автоматических повторных попытках отправки
        "enable.idempotence":True,
        "linger.ms":5
    })

    # Создаём симулятор локаций и датчиков
    simulator=Simulator()

    # Счётчик итераций генерации снимков
    sent=0

    # Флаг обнаружения ошибки доставки сообщения
    failed=Event()

    # функция, вызываемая после получения
    # окончательного результата доставки сообщения в Kafka
    def delivered(err,_msg):
        if err:
            logging.error("Kafka delivery failed: %s",err)
            failed.set()

    try:
        # работает, пока не запрошена остановка
        # и не обнаружена ошибка доставки
        while not stop.is_set() and not failed.is_set():

            # read_control() — чтение актуальных настроек.
            # simulator.generate() — создание снимка
            snapshot=simulator.generate(read_control())
            while not stop.is_set():
                try:
                    # Добавляем сообщение в очередь Kafka Producer
                    producer.produce(
                        KAFKA_RAW_TOPIC,
                        key=snapshot["location_id"],
                        value=json.dumps(
                            snapshot,separators=(",",":")
                        ),
                        on_delivery=delivered
                    )
                    break

                except BufferError:
                    # Если локальная очередь Producer переполнена
                    producer.poll(0.1)

            producer.poll(0)

            sent+=1

            if sent%200==0:
                logging.info(
                    "Produced %s location snapshots",sent
                )

            stop.wait(LOCATION_INTERVAL_SECONDS)

    finally:

        # Перед завершением программы ожидаем до 10 секунд,
        # пока Producer отправит оставшиеся сообщения.
        
        # flush() возвращает количество сообщений,
        # оставшихся в локальной очереди.
        if producer.flush(10) or failed.is_set():
            raise RuntimeError("Not all Kafka snapshots delivered")


if __name__=="__main__":
    main()