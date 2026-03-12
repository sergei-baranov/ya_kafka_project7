import os
import signal
import time

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

load_dotenv(dotenv_path='.env')


MY_TOPIC = os.getenv('MY_TOPIC', 'demo-topic')
MY_CERT = os.getenv(
    'MY_CERT',
    '/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt'
)
MY_UNAME = os.getenv('MY_UNAME_CONSUMER', 'consumer')
MY_UPASS = os.getenv('MY_UPASS_CONSUMER', 'consumer')
MY_REGISTRY_URL = os.getenv(
    'MY_REGISTRY_URL',
    'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443'
)


# Graceful Shutdown: while run
run = True


# Graceful Shutdown: set run to False
def shutdown(sig, frame):
    global run
    print('\nПолучен сигнал останова. Завершаем работу...')
    run = False


# Graceful Shutdown: Регистрируем обработчики сигналов (Ctrl+C и kill)
signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

sr_conf = {
    'url': MY_REGISTRY_URL,
    'basic.auth.user.info': f'{MY_UNAME}:{MY_UPASS}',
    'ssl.ca.location': MY_CERT,
}
sr_client = SchemaRegistryClient(sr_conf)

key_deserializer = AvroDeserializer(sr_client)
value_deserializer = AvroDeserializer(sr_client)

consumer_conf = {
    'bootstrap.servers': ','.join([
        'rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091',
        'rc1a-fjn1h3bohaovs0ut.mdb.yandexcloud.net:9091',
        'rc1a-r671hr9l6m3svvpv.mdb.yandexcloud.net:9091',
    ]),
    'group.id': 'avro-consumer',
    'enable.auto.commit': True,
    'auto.offset.reset': 'earliest',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'SCRAM-SHA-512',
    'sasl.username': MY_UNAME,
    'sasl.password': MY_UPASS,
    'ssl.ca.location': MY_CERT
}

c = Consumer(consumer_conf)
c.subscribe([MY_TOPIC])

try:
    while run:
        msg = c.poll(4)

        if msg is None:
            continue

        # Ошибки самого Kafka-протокола (не исключения, а события)
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                # Дошли до конца партиции — это нормально
                continue
            else:
                print(f'Системная ошибка Kafka: {msg.error()}')
                break

        # Ошибки десериализации (здесь уже ловим исключения)
        try:
            key = key_deserializer(
                msg.key(),
                SerializationContext(msg.topic(), MessageField.KEY)
            )
            value = value_deserializer(
                msg.value(),
                SerializationContext(msg.topic(), MessageField.VALUE)
            )
            print(f'Получен ключ: {key}, значение: {value}')
        except (ValueError, TypeError, Exception) as e:
            # Сюда попадем, если:
            # - В сообщении нет Magic Byte (не Avro)
            # - Данные не соответствуют схеме
            # - Schema Registry недоступен (SchemaRegistryError)
            print(f'Пропускаем битое сообщение на офсете {msg.offset()}: {e}')
            # В серьезных системах такие сообщения отправляют в отдельный топик
            # (Dead Letter Queue), чтобы потом понять, кто "мусорит" в Kafka.

            # ВАЖНО: Если включен auto.commit, сообщение просто пропустится.
            # Если коммитим вручную — надо вызвать c.commit(msg) здесь.
            # у нас включён явно: 'enable.auto.commit': True

            # time.sleep - на случай недоступности Schema Registry,
            # чтобы не задолбать его
            time.sleep(5)

            continue
except KeyboardInterrupt:
    print('Останов по команде пользователя...')
finally:
    c.close()
