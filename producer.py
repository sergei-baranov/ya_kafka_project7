import os

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

load_dotenv(dotenv_path='.env')


MY_TOPIC = os.getenv('MY_TOPIC', 'demo-topic')
MY_CERT = os.getenv(
    'MY_CERT',
    '/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt'
)
MY_UNAME = os.getenv('MY_UNAME_PRODUCER', 'producer')
MY_UPASS = os.getenv('MY_UPASS_PRODUCER', 'producer')
MY_REGISTRY_URL = os.getenv(
    'MY_REGISTRY_URL',
    'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443'
)


def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print("Message delivered to {} [{}]".format(
            msg.topic(), msg.partition())
        )


sr_conf = {
    'url': MY_REGISTRY_URL,
    'basic.auth.user.info': f'{MY_UNAME}:{MY_UPASS}',
    'ssl.ca.location': MY_CERT,
}
sr_client = SchemaRegistryClient(sr_conf)

key_schema = sr_client.get_latest_version(f'{MY_TOPIC}-key').schema
value_schema = sr_client.get_latest_version(f'{MY_TOPIC}-value').schema

key_serializer = AvroSerializer(
    schema_registry_client=sr_client,
    schema_str=key_schema.schema_str
)
value_serializer = AvroSerializer(
    schema_registry_client=sr_client,
    schema_str=value_schema.schema_str
)

producer_conf = {
    'bootstrap.servers': ','.join([
        'rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091',
        'rc1a-fjn1h3bohaovs0ut.mdb.yandexcloud.net:9091',
        'rc1a-r671hr9l6m3svvpv.mdb.yandexcloud.net:9091',
    ]),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'SCRAM-SHA-512',
    'sasl.username': MY_UNAME,
    'sasl.password': MY_UPASS,
    'ssl.ca.location': MY_CERT,

    'on_delivery': delivery_report,
}
avroProducer = Producer(producer_conf)


messages = [
    {
        'key': {
            'id': 1,
            'sid': 'bob1',
        },
        'value': {
            'name': 'Bob',
            'city': 'Manchester',
            'age': 33,
        },
    },
    {
        'key': {
            'id': 2,
            'sid': 'alice1',
        },
        'value': {
            'name': 'Alice',
            'city': 'Liverpool',
            'age': 22,
        },
    },
]

for message in messages:
    # в Schema Registry уже определены схемы
    # demo-topic-key, demo-topic-value;
    serialized_key = key_serializer(
        message['key'],
        SerializationContext(MY_TOPIC, MessageField.KEY)
    )
    serialized_value = value_serializer(
        message['value'],
        SerializationContext(MY_TOPIC, MessageField.VALUE)
    )
    avroProducer.produce(
        topic=MY_TOPIC,
        key=serialized_key,
        value=serialized_value
    )
    avroProducer.flush()
