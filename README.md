# Проект модуля №6 (Kafka в production и интеграция Kafka с Big Data экосистемой): Kafka-кластер в Yandex Cloud, интеграция с NiFi.

## Содержание

### [PART I: Создаём кластер Kafka через PaaS "Managed Service for Kafka"](#paas_managed_kafka)

- [I.1. Перед началом работы: "всякий биллинг", VM, etc.](#prepare)
  - 1...4. "всякий биллинг"
  - [5. Чтобы подключиться изнутри Yandex Cloud, создаём виртуальную машину на основе Linux в той же сети, что и кластер.](#vm)
  - [6. Проверка: подключимся к VM с рабочей машины, обновимся, поставим kafkacat](#vm_check)
  - [7. Полезные ссылки по UI Облака](#ui_links)
- [I.2. Создаём Kafka-кластер](#cluster-create)
- [I.3. Создаём топик](#topic_create)
- [I.4. Создаём пользователей](#users_create)
- [I.5. Подключаемся ко кластеру](#cluster_connect)
  - [1. Получаем FQDN брокера](#brocker_fqdn)
  - [2. На VM, созданной выше, получаем SSL-сертификат яндекса](#YandexInternalRootCA)
  - [3. Подключаемся с SSL с вирт. машины в облаке](#kcat_vm)
  - [4. Попробуем то же с домашней машины](#kafkacat_home)
- [I.6. Забыли про log.retention.ms, log.segment.bytes. Выставим в yc-консоли.](#yc_topic_update)
- [I.7. Как приостанавливать кластер, чтобы не тратить баланс](#cluster_stop)
- [I.8. Schema Registry](#schema_registry)
  - [1. Инструкции от yandex.cloud](#ya_cloud_tuts)
  - [2. Разрешить доступ на 443-й порт](#rules_443)
  - [3. Субъекты](#schema_registry_subjects)
  - [4. Авторизация в Managed Schema Registry](#schema_registry_auth)
  - [5. Создаём Avro-схемы и отправляем/смотрим их по REST API](#schema_registry_rest)
- [I.9. Python workers](#python_workers)
  - [1. Ставим venv, уходим в изолированное окружение, ставим необходимые зависимости](#python_vm_venv)
  - [2. Запускаем producer](#python_vm_producer)
  - [3. Запускаем consumer](#python_vm_consumer)

### [PART II: Разворачиваем NiFi, интегрируем с managed Kafka-кластером](#nifi)

- [II.1. Общее описание и предварительный план](#nifi_plan)
- [II.2. truststore.jks для NiFi](#nifi_truststore)
- [II.3. compose.yaml](#nifi_compose_home)
- [II.4. Запускаемся на домашней машине](#nifi_compose_home_up)
- [II.5. Controller Services: StandardRestrictedSSLContextService](#nifi_StandardRestrictedSSLContextService)
- [II.6. Controller Services: ConfluentSchemaRegistry](#nifi_ConfluentSchemaRegistry)
- [II.7. Controller Services: AvroReader + ConfluentEncodedSchemaReferenceReader](#nifi_AvroReader)
- [II.8. Controller Services: JsonRecordSetWriter](#nifi_JsonRecordSetWriter)
- [II.9. Processor: ConsumeKafka + Controller Services: Kafka3ConnectionService](#nifi_ConsumeKafka)
- [II.10. Processor: PutFile + relationships](#nifi_PutFile)
- [II.11. Запускаемся](#nifi_run)
- [II.12. Перезаливаем схемы в Registry (jq slurpfile vs. rawfile)](#nifi_jq)
- [II.13. Перезапускаем ConsumeKafka](#nifi_success)
- [II.14. Processor: UpdateAttribute](#nifi_UpdateAttribute)
- [II.15. Запускаемся опять (JSONL)](#nifi_jsonl)
- [II.16. ConsumeKafka: AvroReader для Ключа: Output Strategy Wrapper, Key Format Record, etc.](#nifi_key)
- [II.17. Итого](#nifi_summary)

---

## <a name="paas_managed_kafka">PART I: Создаём кластер Kafka через PaaS "Managed Service for Kafka"</a>

Идём по пунктам согласно инструкции [Как начать работать с Managed Service for Apache Kafka](https://yandex.cloud/ru/docs/managed-kafka/quickstart).

### <a name="prepare">I.1. Перед началом работы: "всякий биллинг", VM, etc.</a>

#### 1. Перейдите в [консоль управления](https://console.yandex.cloud/), затем войдите в Yandex Cloud или зарегистрируйтесь, если вы еще не зарегистрированы.
#### 2. Если у вас еще нет каталога, создайте его.

Уже зарегистрирован. Каталог есть.

При этом: давно не пользовался, и статус облака - `Creating`.

![yacloud_creating](./screenshots/yacloud_creating.png)

`Чтобы активировать облако, привяжите его к платёжному аккаунту.`

Пойдём привяжем к платёжному аккаунту.

Концепция - [тут](https://yandex.cloud/ru/docs/billing/concepts/billing-account), там же есть ссылка на сервис [Yandex Cloud Billing](https://center.yandex.cloud/billing/accounts), который перебрасывает на конкретный адрес типа `https://center.yandex.cloud/billing/accounts/.../overview`. Вообще эту ссылку они рекомендуют искать в письмах (я действительно нашёл, в письме от 24-го года, сохранил в vault с доступами и т.п.).

![bill_acc_red](./screenshots/bill_acc_red.png)

Про всякие гранты не думаем, так как уже использовал в 24-м году.

Нажимаем на кнопку "Перейти на платную версию". Облако переходит в статус `Active`.

![bill_acc_green](./screenshots/bill_acc_green.png)

Банковская карта привязана с прошлых времён, поэтому просто пополняю баланс на "пару денег".

Далее идём привязывать облако к платёжному аккаунту: `https://center.yandex.cloud/billing/accounts/.../billable-entities`.

Жмём "Привязать", видим облако во списке привязанных. Идём в dashboard каталога `https://console.yandex.cloud/folders/.../dashboard` и видим, что облако перестало показывать часики статуса "Creating".

![yacloud_active](./screenshots/yacloud_active.png)

Теперь можно с каталогом работать.

#### 3. [Назначьте](https://yandex.cloud/ru/docs/iam/operations/roles/grant) вашему аккаунту в Yandex Cloud роль `vpc.user` и роль `managed-kafka.editor` или выше. Эти роли позволяют создать кластер.

Под "вашему аккаунту" инструкция подразумевает Организацию (сущность самого высокого уровня, над Каталогом и Облаком)? Наверное да. Назначим на Организацию.

Делать это будем через `Интерфейс Cloud Center` (другие варианты из  [инструкции](https://yandex.cloud/ru/docs/iam/operations/roles/grant#cloud-center_1) - `CLI`, `Terraform`, `API`).

Идём в [Yandex Identity Hub](https://center.yandex.cloud/organization), на панели слева выбираем [Права доступа](https://center.yandex.cloud/organization/acl).

У меня уже есть какие-то роли, поэтому жму на "Редактировать роли" на строчке со мною.

Там назначаю себе роль `vpc.user` (вбиваем в поиск название роли)

![role_vpc_user](./screenshots/role_vpc_user.png)

и аналогично - роль `managed-kafka.editor`

![add_roles](./screenshots/add_roles.png)

**NB**: далее в инструкциях будут указания на добавления ролей, например для указания ssh-ключей и т.п., но я думаю, что они все поглотились моей ролью `organization-manager.organizations.owner`, так как всё прошло гладко, и никаких ролей я больше себе не добавлял.

#### 4. Для внешнего доступа к будущему кластеру ставим пометку в затылке на следующий этап

```
Чтобы подключиться к кластеру из интернета,
включите публичный доступ к кластеру при его создании.
```

#### <a name="vm">5. Чтобы подключиться изнутри Yandex Cloud, создаём виртуальную машину на основе Linux в той же сети, что и кластер.</a>

Тут идём по инструкции [Создание виртуальной машины Linux](https://yandex.cloud/ru/docs/compute/quickstart/quick-create-linux).

Есть ещё инструкция [Создать виртуальную машину из публичного образа Linux](https://yandex.cloud/ru/docs/compute/operations/vm-create/create-linux-vm#console_1)

- с биллингом разобрались выше
- выбрал Ubuntu 24, 20ГБ диск HDD, 2 vCPU, 2ГБ RAM
- пользователя назвал yakafka, машину назвал yakafka
- ввёл открытый ssh-ключ алгоритма ed25519, который у меня уже был на машине рабочей локальной
- расчётная цена 2... в месяц при работе 720 часов в месяц, без учёта трафика и т.п.

![vm](screenshots/vm.png)

![vm2](screenshots/vm2.png)

#### <a name="vm_check">6. Проверка: подключимся к VM с рабочей машины, обновимся, поставим `kafkacat`</a>

```bash
vonbraun@VonBraun:~$ ssh -l yakafka 93.77.177.76
...
This key is not known by any other names
Are you sure you want to continue connecting (yes/no/[fingerprint])? yes
...
Ubuntu comes with ABSOLUTELY NO WARRANTY, to the extent permitted by
applicable law.
yakafka@yakafka:~$

yakafka@yakafka:~$ sudo apt-get update
...
yakafka@yakafka:~$ sudo apt-get upgrade
...

yakafka@yakafka:~$ sudo apt-get install kafkacat
...
```

#### <a name="ui_links">7. Полезные ссылки по UI Облака</a>

Плейсхолдеры в ссылках:

- `{acc}` - id Платёжного аккаунта
- `{cloud}` - id Облака
- `{catalog}` - id Каталога
- `{cluster}` - id Kafka-кластера

Ссылки:

- [Данные профиля](https://myaccount.yandex.cloud/profile)
- [Дашборд организации](https://center.yandex.cloud/)
- Платёжный аккаунт: `https://center.yandex.cloud/billing/accounts/{acc}/overview`
- Растраты по аккаунту: `https://center.yandex.cloud/billing/accounts/{acc}/detail?tab=product`
- Дашборд Каталога: `https://console.yandex.cloud/folders/{catalog}/dashboard`
- Managed Service for Kafka: `https://console.yandex.cloud/folders/{catalog}/managed-kafka/clusters`
- Рабочий Кафка-кластер: `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/`



### <a name="cluster-create">I.2. Создаём Kafka-кластер</a>

В консоли управления выбираем каталог, в котором нужно создать кластер, переходим в сервис `Managed Service for Kafka`, далее действуем согласно инструкции [Создание кластера Apache Kafka](https://yandex.cloud/ru/docs/managed-kafka/operations/cluster-create).

- Имя кластера: `kafka_ya_module6`
- Версия: `3.9`
- Реестр схем данных: `Да`
- Kafka Rest API: `Нет`
- Kafka UI: `Нет`

- Вычислит. ресурсы хоста: `Intel Ice Lake, s3-c2-m8 (2 cores vCPU, 8 ГБ Память)`
- Тип диска: `Network SSD 32 ГБ`
- Максимальный размер хранилища: `64 ГБ`

- Зона доступности: одна, `ru-central1-a`
- Публичный доступ: `Да`

- Количество брокеров в зоне: `3`
- Сервис координации: `KRaft (на отдельных хостах)`

- Настройки Kafka: `не менял`

- Вычислит. ресурсы нодам Кафки: `Intel Ice Lake, s3-c2-m8 (2 cores vCPU, 8 ГБ Память)`
- Размер хранилища KRaft: `Network SSD 10 ГБ`

Предварительно по деньгам:

31... в месяц с НДС:

| Позиция | Сумма |
|---------|-------|
| Выч. ресурсы хостов-брокеров Kafka, Intel Ice Lake, 100% vCPU | 7... |
| Выч. ресурсы хостов-брокеров Kafka, Intel Ice Lake, RAM | 7... |
| Выч. ресурсы хостов KRaft, Intel Ice Lake, 100% vCPU | 7... |
| Выч. ресурсы хостов KRaft, Intel Ice Lake, RAM | 7... |
| Публичный IP-адрес | ... |
| Хранилище на сетевых SSD-дисках | ... |

Нажимаем "Создать", орно перебрасывает нас на страницу со списком кластеров (`https://console.yandex.cloud/folders/{catalog}/managed-kafka/clusters`) и показывает, что он создаётся:

![cluster_creating](./screenshots/cluster_creating.png)

Через некоторое время кластер создаётся:

![cluster_alive](./screenshots/cluster_alive.png)

Смотрим его хосты (`https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/hosts`):

![cluster_hosts](./screenshots/cluster_hosts.png)

Смотрим его логи (`https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/logs`):

![cluster_logs](./screenshots/cluster_logs.png)

**И так далее.**

### <a name="topic_create">I.3. Создаём топик</a>

Идём в топики кластера `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/topics`.

Нажимаем "Создать топик".

`https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/topics/create`

![topic_create](./screenshots/topic_create.png)

Создаём топик `demo-topic` на `3` партиции, с фактором репликации `3`, политика удаления - `delete`.

Видим его во списке топиков кластера `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/topics`:

![topic](./screenshots/topic.png)

Видим его детали `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/topics/topic/demo-topic`:

![topic_details](./screenshots/topic_details.png)

### <a name="users_create">I.4. Создаём пользователей</a>

Создадим трёх пользователей: `topicadmin`, `consumer`, `producer`.

Идём в `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/users` и жмём "Создать пользователя" три раза:

![user_create_producer](./screenshots/user_create_producer.png)

![user_create_consumer](./screenshots/user_create_consumer.png)

![user_create_topicadmin](./screenshots/user_create_topicadmin.png)

Видим пользователей во списке:

![users](./screenshots/users.png)


### <a name="cluster_connect">I.5. Подключаемся ко кластеру</a>

#### <a name="brocker_fqdn">1. Получаем FQDN брокера</a>

Идём в хосты `https://console.yandex.cloud/folders/{catalog}/managed-kafka/cluster/{cluster}/hosts` и копируем FQDN **брокера** (не контрорллера, в колонке "роль" значение `KAFKA`, не `KRAFT`).

Лучше все три:

- `rc1a-87h612845mnjh8l3.mdb.yandexcloud.net`
- `rc1a-fjn1h3bohaovs0ut.mdb.yandexcloud.net`
- `rc1a-r671hr9l6m3svvpv.mdb.yandexcloud.net`

#### <a name="YandexInternalRootCA">2. На VM, созданной выше, получаем SSL-сертификат яндекса</a>

```bash
mkdir -p /usr/local/share/ca-certificates/Yandex/ && \
sudo wget "https://storage.yandexcloud.net/cloud-certs/CA.pem" \
     --output-document /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt && \
sudo chmod 0655 /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt
```

```bash
yakafka@yakafka:~$ mkdir -p /usr/local/share/ca-certificates/Yandex/

yakafka@yakafka:~$ sudo wget "https://storage.yandexcloud.net/cloud-certs/CA.pem" \
     --output-document /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt
...
Saving to: ‘/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt’

/usr/local/share/ca-certificates 100%[==========================================================>]   3.50K  --.-KB/s    in 0s      

2026-03-11 14:15:12 (773 MB/s) - ‘/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt’ saved [3579/3579]

yakafka@yakafka:~$ ls /usr/local/share/ca-certificates/Yandex
YandexInternalRootCA.crt

yakafka@yakafka:~$ sudo chmod 0655 /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt

yakafka@yakafka:~$ ls -lah /usr/local/share/ca-certificates/Yandex
total 12K
drwxr-xr-x 2 root root 4.0K Mar 11 14:15 .
drwxr-xr-x 3 root root 4.0K Mar 11 13:59 ..
-rw-r-xr-x 1 root root 3.5K Feb 18  2019 YandexInternalRootCA.crt
```

#### <a name="kcat_vm">3. Подключаемся с SSL с вирт. машины в облаке</a>

Используем `kcat` (бывший `kafkacat`)

**Consumer:**

```bash
yakafka@yakafka:~$ kcat -C \
         -b rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091 \
         -t demo-topic \
         -X security.protocol=SASL_SSL \
         -X sasl.mechanism=SCRAM-SHA-512 \
         -X sasl.username="consumer" \
         -X sasl.password="***" \
         -X ssl.ca.location=/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt -Z -K:
% Reached end of topic demo-topic [1] at offset 0
% Reached end of topic demo-topic [0] at offset 0
% Reached end of topic demo-topic [2] at offset 0
```

**Producer:**

```bash
yakafka@yakafka:~$ echo "test message" | kcat -P \
    -b rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091 \
    -t demo-topic \
    -k key \
    -X security.protocol=SASL_SSL \
    -X sasl.mechanism=SCRAM-SHA-512 \
    -X sasl.username="producer" \
    -X sasl.password="***" \
    -X ssl.ca.location=/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt -Z
yakafka@yakafka:~$
```

**Consumer:**

```bash
% Reached end of topic demo-topic [0] at offset 0
% Reached end of topic demo-topic [2] at offset 0
key:test message
% Reached end of topic demo-topic [1] at offset 1
```

#### <a name="kafkacat_home">4. Попробуем то же с домашней машины</a>

Используем `kafkacat` (Убунта 22-я, не 24-я)

```bash
vonbraun@VonBraun:~$ mkdir -p ~/.ssh/Yandex
vonbraun@VonBraun:~$ sudo wget "https://storage.yandexcloud.net/cloud-certs/CA.pem" \
     --output-document ~/.ssh/Yandex/YandexInternalRootCA.crt
...
Saving to: ‘/home/vonbraun/.ssh/Yandex/YandexInternalRootCA.crt’

/home/vonbraun/.ssh/Yandex/Yande 100%[==========================================================>]   3,50K  --.-KB/s    in 0s      

2026-03-11 17:45:46 (1,14 GB/s) - ‘/home/vonbraun/.ssh/Yandex/YandexInternalRootCA.crt’ saved [3579/3579]

vonbraun@VonBraun:~$ sudo chmod 0655 ~/.ssh/Yandex/YandexInternalRootCA.crt

vonbraun@VonBraun:~$ echo "test message 777" | kafkacat -P \
    -b rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091 \
    -t demo-topic \
    -k key \
    -X security.protocol=SASL_SSL \
    -X sasl.mechanism=SCRAM-SHA-512 \
    -X sasl.username="producer" \
    -X sasl.password="***" \
    -X ssl.ca.location=/home/vonbraun/.ssh/Yandex/YandexInternalRootCA.crt -Z
vonbraun@VonBraun:~$

vonbraun@VonBraun:~$ kafkacat -C \
         -b rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091 \
         -t demo-topic \
         -X security.protocol=SASL_SSL \
         -X sasl.mechanism=SCRAM-SHA-512 \
         -X sasl.username="consumer" \
         -X sasl.password="***" \
         -X ssl.ca.location=/home/vonbraun/.ssh/Yandex/YandexInternalRootCA.crt -Z -K:
key:test message
key:test message 777
% Reached end of topic demo-topic [1] at offset 2
% Reached end of topic demo-topic [0] at offset 0
% Reached end of topic demo-topic [2] at offset 0
^C
vonbraun@VonBraun:~$
```

**Работает!**

### <a name="yc_topic_update">I.6. Забыли про log.retention.ms, log.segment.bytes. Выставим в yc-консоли.</a>

- `log.retention.ms`: 4 часа = `14400000` ms
- `log.segment.bytes`: 100 мегабайт = `104857600` байт

1. Реинициализируем `yc` на домашней машине:

```bash
vonbraun@VonBraun:~$ yc init
Welcome! This command will take you through the configuration process.
Pick desired action:
 [1] Re-initialize this profile 'default' with new settings 
...
```

Как получить OAuth-токен и т.п. - см. `https://yandex.cloud/ru/docs/cli/quickstart#yandex-account_1`.

2. Посмотрим на описание топика

```bash
vonbraun@VonBraun:~$ yc managed-kafka topic get demo-topic --cluster-name kafka_ya_module6
name: demo-topic
cluster_id: c9q79gu8u5rkgu52gj7t
partitions: "3"
replication_factor: "3"
topic_config_3:
  cleanup_policy: CLEANUP_POLICY_DELETE
  compression_type: COMPRESSION_TYPE_UNCOMPRESSED
```

3. Выставим желаемые свойства

Сначала обновим `yc`, чтобы оно умело в Кафку 3.9

```bash
vonbraun@VonBraun:~$ yc components update
Installing yc 0.198.0 ...
...
```

Теперь поменяем свойства топика:

```bash
vonbraun@VonBraun:~$ yc managed-kafka topic update demo-topic \
  --cluster-name kafka_ya_module6 \
  --retention-ms 14400000 \
  --segment-bytes 104857600
done (23s)
name: demo-topic
cluster_id: c9q79gu8u5rkgu52gj7t
partitions: "3"
replication_factor: "3"
topic_config_3:
  cleanup_policy: CLEANUP_POLICY_DELETE
  compression_type: COMPRESSION_TYPE_UNCOMPRESSED
  retention_ms: "14400000"
  segment_bytes: "104857600"

vonbraun@VonBraun:~$
```

И убедимся в UI:

![topic_del_props](./screenshots/topic_del_props.png)

**Всё получилось.**

### <a name="cluster_stop">I.7. Как приостанавливать кластер, чтобы не тратить баланс</a>

Идём ко списку кафка-кластеров `https://console.yandex.cloud/folders/{catalog}/managed-kafka/clusters`

и останавливаем желаемый:

![cluster_stop](./screenshots/cluster_stop.png)

Запускаем так же.

### <a name="schema_registry">I.8. Schema Registry</a>

Когда мы разворачивали Managed Kafka, мы выставили чекбокс "Реестр схем данных: `Да`".

#### <a name="ya_cloud_tuts">1. Инструкции от yandex.cloud</a>

- [Управление схемами данных](https://yandex.cloud/ru/docs/managed-kafka/concepts/managed-schema-registry)
- [Настройка групп безопасности](https://yandex.cloud/ru/docs/managed-kafka/operations/connect/#cloud_1)
- [Использование Managed Schema Registry с Yandex Managed Service for Apache Kafka](https://yandex.cloud/ru/docs/tutorials/dataplatform/managed-schema-registry).
- [Работа с управляемым реестром схем формата данных с помощью REST API](https://yandex.cloud/ru/docs/managed-kafka/tutorials/managed-schema-registry-rest)

#### <a name="rules_443">2. Разрешить доступ на 443-й порт</a>

```
Чтобы разрешить использование API Managed Service for Apache Kafka
(например, для работы с Managed Schema Registry),
добавьте правило для входящего трафика:

Диапазон портов — 443.
Протокол — TCP.
Источник — CIDR.
CIDR блоки — 0.0.0.0/0.
```

Идём в Группы Безопасности нашего Каталога: `https://console.yandex.cloud/folders/{catalog}/vpc/security-groups`.

![security_groups](./screenshots/security_groups.png)

И там, насколько я понимаю, вообще все диапазоны нараспашку.

![sec_rules](./screenshots/sec_rules.png)

"Ну и славно", ничего добавлять не надо... (не думаю, что это реально славно, но проект учебный, и будет удалён в ближайшее время).

#### <a name="schema_registry_subjects">3. Субъекты</a>

```
Для схем используются субъекты (subjects) — названия,
под которыми регистрируются схемы.
Для записи и чтения схем Apache Kafka использует субъекты
<название_топика>-key или <название_топика>-value
в зависимости от того, регистрируется ли схема для ключа или значения.

В субъекте указывается топик, в который публикуются сообщения.
```

```
Если пользователю назначена роль `ACCESS_ROLE_CONSUMER`
или `ACCESS_ROLE_PRODUCER` на конкретный топик,
пользователь может управлять субъектами `<название_топика>-key`,
`<название_топика>-value` и `<название_топика>`.
```

- Пользователю с ролью `ACCESS_ROLE_PRODUCER` для топика доступны любые операции над субъектами, связанными с этим топиком.
- Пользователю с ролью `ACCESS_ROLE_CONSUMER` для топика доступны операции чтения над субъектами, связанными с этим топиком.


Мы выше по тексту пользователям `producer` и `consumer` давали такие права на топик `demo-topic`.

#### <a name="schema_registry_auth">4. Авторизация в Managed Schema Registry</a>

```
При работе с API Managed Schema Registry через SSL-соединение
необходимо настроить тот же клиентский SSL-сертификат,
что и для подключения к хостам-брокерам.
```

Прекрасно


#### <a name="schema_registry_rest">5. Создаём Avro-схемы и отправляем/смотрим их по REST API</a>

**NB: во второй части проекта мы это немножко переделаем, см. часть про NiFi**

Сначала ставим `curl` и `jq` на VM

```
yakafka@yakafka:~$ sudo apt install curl -y
...
yakafka@yakafka:~$ sudo apt install jq -y
...
```

Просто тупо воспроизведём инструкции из учебника "[Работа с управляемым реестром схем формата данных с помощью REST API](https://yandex.cloud/ru/docs/managed-kafka/tutorials/managed-schema-registry-rest)".

Ключ:

```
{
  "id": <int>,
  "sid": "<string>"
}
```

Значение:

```
{
  "name": "<string>",
  "city": "<string>",
  "age": <int>
}
```

1. Создаём файл `schema-key.json`

```json
{
  "type": "record",
  "name": "my_key",
  "fields": [
    {
      "name": "id",
      "type": "int"
    },
    {
      "name": "sid",
      "type": "string"
    }
  ]
}

```

```bash
yakafka@yakafka:~$ touch schema-key.json
yakafka@yakafka:~$ nano schema-key.json
...
```

2. `POST /subjects/(subject)/versions` `demo-topic-key`

- subject у нас должен быть в данном случае: `demo-topic-key`
- FQDN хоста-брокера: `rc1a-87h612845mnjh8l3.mdb.yandexcloud.net`
- пользователь: `producer`
- сертификат: `/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt`


```bash
yakafka@yakafka:~$ jq \
    -n --slurpfile data schema-key.json \
    '{
       "schemaType": "AVRO",
       "schema": "\($data)"
    }' \
| curl \
      --request POST \
      --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-key/versions' \
      --user producer:*** \
      --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
      --data "@-"
{"id":1}

yakafka@yakafka:~$
```

Ответ: `{"id":1}`, так и ожидали.

3. Создаём файл `schema-value.json`

```json
{
  "type": "record",
  "name": "my_value",
  "fields": [
    {
      "name": "name",
      "type": "string"
    },
    {
      "name": "city",
      "type": "string"
    },
    {
      "name": "age",
      "type": "int"
    }
  ]
}

```

```bash
yakafka@yakafka:~$ touch schema-value.json
yakafka@yakafka:~$ nano schema-value.json
...
```

4. `POST /subjects/(subject)/versions` `demo-topic-value`

- subject у нас должен быть в данном случае: `demo-topic-value`
- FQDN хоста-брокера: `rc1a-87h612845mnjh8l3.mdb.yandexcloud.net`
- пользователь: `producer`
- сертификат: `/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt`

```bash
yakafka@yakafka:~$ jq \
    -n --slurpfile data schema-value.json \
    '{
       "schemaType": "AVRO",
       "schema": "\($data)"
    }' \
| curl \
      --request POST \
      --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-value/versions' \
      --user producer:*** \
      --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
      --data "@-"
{"id":2}

yakafka@yakafka:~$
```

Ответ: `{"id":2}`, так и ожидали.

5. Получаем идентификаторы схем формата данных для ключа и значения.

```bash
yakafka@yakafka:~$ curl -s \
    --request GET \
    --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/schemas' \
    --user producer:*** \
    --header 'Accept: application/vnd.schemaregistry.v1+json' \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
| jq
[
  {
    "id": 1,
    "schema": "[{\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"sid\",\"type\":\"string\"}],\"name\":\"my_key\",\"type\":\"record\"}]",
    "schemaType": "AVRO",
    "subject": "demo-topic-key",
    "version": 1
  },
  {
    "id": 2,
    "schema": "[{\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}],\"name\":\"my_value\",\"type\":\"record\"}]",
    "schemaType": "AVRO",
    "subject": "demo-topic-value",
    "version": 1
  }
]
yakafka@yakafka:~$
```

Можем посмотреть так же ответы на запросы типа `/subjects` и `subjects/<название_схемы>/versions`

6. `/subjects`

```bash
yakafka@yakafka:~$ curl -s \
    --request GET \
    --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects' \
    --user producer:*** \
    --header 'Accept: application/vnd.schemaregistry.v1+json' \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
| jq
[
  "demo-topic-key",
  "demo-topic-value"
]
```

7. `/subjects/demo-topic-key/versions`

```bash
yakafka@yakafka:~$ curl -s \
    --request GET \
    --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-key/versions' \
    --user producer:** \
    --header 'Accept: application/vnd.schemaregistry.v1+json' \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
| jq
[
  1
]
```

8. `/subjects/demo-topic-value/versions`

```bash
yakafka@yakafka:~$ curl -s \
    --request GET \
    --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-value/versions' \
    --user producer:*** \
    --header 'Accept: application/vnd.schemaregistry.v1+json' \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
| jq
[
  1
]
```

### <a name="python_workers">I.9. Python workers</a>

**NB**: Предполагается, что мы не пропустили предыдущий шаг по созданию схем в Schema Registry.

В Kafka Managed Service от Yandex по умолчанию используется стратегия именования TopicNameStrategy. Это значит, что Registry ищет схемы с именами:
- Для ключа: <название_топика>-key
- Для значения: <название_топика>-value

Но вроде бы это всё работает с автопоиском схем только в java, в python в producer.py всё одно сами будем вытаскивать из Registry при помощи `SchemaRegistryClient`, далее передавать в `AvroSerializer`.

Но искать мы будем схемы именно по описанному неймингу, так как согласно ему и создавали их по Schema Registry REST API 

**NB**: В Yandex Cloud Managed Kafka для Schema Registry используется порт 443 (HTTPS), а не стандартный 8081.


Код смотрим в `./producer.py`, `./consumer.py`.

#### <a name="python_vm_venv">1. Ставим venv, уходим в изолированное окружение, ставим необходимые зависимости</a>

**NB**: не надо вестись на советы типа `try apt install python3-xyz, where xyz is the package you are trying to install` при получении ответа типа `externally-managed-environment` на попытки ставить либы pip-м глобально. Надо уйти в виртуальное окружение.

```bash
yakafka@yakafka:~$ sudo apt install python3.12-venv
...
yakafka@yakafka:~$ python3 -m venv ./.venv
...
yakafka@yakafka:~$ source ./.venv/bin/activate
...
(.venv) yakafka@yakafka:~$ pip install --upgrade pip
...
(.venv) yakafka@yakafka:~$ pip install "confluent-kafka[avro]" fastavro
...

(.venv) yakafka@yakafka:~$ pip list
Package            Version
------------------ ---------
anyio              4.12.1
attrs              25.4.0
Authlib            1.6.9
avro               1.12.1
cachetools         7.0.5
certifi            2026.2.25
cffi               2.0.0
charset-normalizer 3.4.5
confluent-kafka    2.13.2
cryptography       46.0.5
fastavro           1.12.1
h11                0.16.0
httpcore           1.0.9
httpx              0.28.1
idna               3.11
pip                26.0.1
pycparser          3.0
requests           2.32.5
typing_extensions  4.15.0
urllib3            2.6.3

(.venv) yakafka@yakafka:~$ python -V
Python 3.12.3
```

```bash
yakafka@yakafka:~$ sudo apt install python3-pip
...
yakafka@yakafka:~$ sudo apt install python3-confluent-kafka
...
yakafka@yakafka:~$ sudo apt install python3-avro
...
yakafka@yakafka:~$ pip install "confluent-kafka[avro]" fastavro --break-system-packages
...
```

#### <a name="python_vm_producer">2. Запускаем producer</a>

```bash
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [1]
Message delivered to demo-topic [0]
```

#### <a name="python_vm_consumer">3. Запускаем consumer</a>

```bash
(.venv) yakafka@yakafka:~$ python consumer.py
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
^C
Получен сигнал остановки. Завершаем работу...
(.venv) yakafka@yakafka:~$ 
```

**Всё прекрасно.**


## <a name="nifi">PART II: Разворачиваем NiFi, интегрируем с managed Kafka-кластером</a>

### <a name="nifi_plan">II.1. Общее описание и предварительный план</a>

`NiFi` в виде `PaaS` у яндекс-облака нет. Разворачиваем сами.

Думаю, что нет разницы в данном случае (раз мы настроили публичный доступ к Кафка-кластеру в облаке), развернём мы NiFi на VM в облаке или на домашней машине.

**Из особенностей ожидаем:**

- SSL-транспорт к узлам Кафки и Schema Registry
- работа с топиком, который связан с avro-схемой в Schema Rgistry

Читать будем топик `demo-topic`, уже настроенный выше, а писать будем в файл, для упрощения демонстрационного проекта.

Разворачивать `NiFi` будем через `docker compose`, далее будем средствами самого `NiFi` обеспечивать SSL, работу через схему и т.п.

`NiFi` будем ставить версии `2.8.0`.

**Предварительный** план:

**NB: читаем дальше поток пунктов, потому что ПЕРВОНАЧАЛЬНЫЙ ПЛАН ДАЛЕЕ В ЗНАЧИТЕЛЬНОЙ СТЕПЕНИ МОДИФИЦИРУЕТСЯ.**

- делаем `truststore.jks` на основе сертификата `YandexInternalRootCA.crt`, чтобы пробросить его в контейнер `volume`-ом
- разворачиваем контейнер с `NiFi` (`apache/nifi:2.8.0`)
- далее всё "визуально" в NiFi:
  - настраиваем сервис `StandardRestrictedSSLContextService`
  - настраиваем сервис `ConfluentSchemaRegistry` (выбрать настроенный выше сервис в качестве `SSL Context Service`)
  - ConsumeKafka (выбрать настроенный выше сервис в качестве `SSL Context Service`)
    - Record Reader: `AvroReader` (использовать созданный выше `ConfluentSchemaRegistry` и указать `Strategy: Confluent Content-Encoded`)
  - что-то для записи в файл, сервис `JsonRecordSetWriter` и процессор `PutFile`

**Разворачивать будем на локальной машине. Думаю, если оно заработает с домашней машины с кластером в облаке - то изнутри облака заработает тем более (минус проблемы внешнего доступа ко кластеру, плюс тонкость с пробросом UI наружу, несущественно).**

### <a name="nifi_truststore">II.2. truststore.jks для NiFi</a>

И на домашней машине, и на облачной, путь к сертификату одинаковый:

```bash
...$ keytool -importcert -alias yandex-ca \
-file /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
-keystore ./truststore.jks -storepass *** -noprompt
Certificate was added to keystore

```

Пароль вносим в `.env`-файл на ключ `NIFI_TRUSTSTORE_PWD`.

### <a name="nifi_compose_home">II.3. compose.yaml</a>

**Итогово - см. `./compose.yaml`**

, а для старту там примерно такое:

```yaml
services:
  nifi:
    image: apache/nifi:2.8.0
    ports:
      - "8443:8443"
    environment:
      - NIFI_WEB_HTTPS_PORT=8443
      - SINGLE_USER_CREDENTIALS_USERNAME=${NIFI_UI_UNAME}
      - SINGLE_USER_CREDENTIALS_PASSWORD=${NIFI_UI_UPWD}
    volumes:
      - ./truststore.jks:/opt/nifi/nifi-current/conf/truststore.jks:ro
      - ./nifi_data:/opt/nifi/nifi-current/data

```

`NIFI_UI_UNAME` и `NIFI_UI_UPWD` вносим в `.env`-файл.

### <a name="nifi_compose_home_up">II.4. Запускаемся на домашней машине</a>

```bash
tesla@tesla:...$ sudo docker compose --env-file .env.example up -d
...

tesla@tesla:...$ sudo docker logs ya_kafka_project7-nifi-1
...
NIFI_WEB_PROXY_HOST was not set but NiFi is configured to run in a secure mode. The NiFi UI may be inaccessible if using port mapping or connecting through a proxy.
...
ERROR: Password must be at least 12 characters
...
```

- Останавливаем,
- удлинняем пароль для UI в env-файле,
- задаём имя контейнеру (забыли) `container_name: nifi`,
- выставляем `- NIFI_WEB_PROXY_HOST=localhost:8443,127.0.0.1:8443,${NIFI_ALLOW_HOST}`
- в `env`-файл прописал `NIFI_ALLOW_HOST=192.168.100.225:8443` (домашняя хостовая машина)
- запускаемся:

```bash
tesla@tesla:...$ sudo docker compose --env-file .env.example down -v
[+] down 2/2
 ✔ Container ya_kafka_project7-nifi-1 Removed    1.5s
 ✔ Network ya_kafka_project7_default  Removed    0.2s

tesla@tesla:...$ sudo docker compose --env-file .env.example up -d

[+] up 2/2
 ✔ Network ya_kafka_project7_default Created    0.0s
 ✔ Container nifi                    Created    0.1s

tesla@tesla:...$ sudo docker ps -a
... Up 8 seconds ... 0.0.0.0:8443->8443/tcp, [::]:8443->8443/tcp   nifi

tesla@tesla:...$ sudo docker logs nifi
... всё норм, сплошные INFO
```

Идём в веб-интерфейс на `https://192.168.100.225:8443/nifi/#/login`

![nifi_home_login](./screenshots/nifi_home_login.png)

Вводим переденные в контейнер креденшлы, попадаем в NiFi, **ура**

![nifi_home_tabularasa](./screenshots/nifi_home_tabularasa.png)

### <a name="nifi_StandardRestrictedSSLContextService">II.5. Controller Services: StandardRestrictedSSLContextService</a>

Добавляем сервис в canvas: правой кнопкой мыши на канвасе, в контекстном меню позиция "Controller Services", далее вводим нахвание в поиск:

![StandardRestrictedSSLContextService_add](./screenshots/StandardRestrictedSSLContextService_add.png)

Жмём "Add" и редактируем.

![StandardRestrictedSSLContextService_edit](./screenshots/StandardRestrictedSSLContextService_edit.png)

Заполняем поля:

- `Truststore Filename`: `/opt/nifi/nifi-current/conf/truststore.jks` (как прописали в Docker Compose).
- `Truststore Password`: который придумали при создании truststore и прописали в env.
- `Truststore Type`: `JKS`.

Жмём "Apply", потом "Enable".

ОНО не отображается на рабочем поле визуально, и "это нормально": Controller Services - это "невидимые" службы поддержки. Они не отображаются на рабочем поле (Canvas) в виде прямоугольничкой, как обычные процессоры.

Мы увидим этот сервис на следующем шаге в настройках `ConfluentSchemaRegistry`.

### <a name="nifi_ConfluentSchemaRegistry">II.6. Controller Services: ConfluentSchemaRegistry</a>

Далее там же в `Controller Services` (в нас уже есть список из одного сервиса) плюсиком добавляем сервис `ConfluentSchemaRegistry`.

![ConfluentSchemaRegistry_add](./screenshots/ConfluentSchemaRegistry_add.png)

Жмём "Add" и редактируем.

![ConfluentSchemaRegistry_edit](./screenshots/ConfluentSchemaRegistry_edit.png)

Заполняем поля:

- `SSL Context Service`: выбираем созданный нами на предыдущем шаге сервис класса `StandardRestrictedSSLContextService`
- `Schema Registry URL`: вводим адрес нашего брокера в облаке (он есть у нас в `env`-файле в переменной `MY_REGISTRY_URL`, например)
- `Authentication Type`: `BASIC`
- `Username`, `Password` - креденшлы консьюмера (мы выше уже читали схемы с использованием его его креденшлов, когда настраивали кафка-кластер, и вносили их в env-файл в переменные `MY_UNAME_CONSUMER` и `MY_UPASS_CONSUMER`)

Жмём "Apply", потом "Enable".

Теперь у нас уже два сервиса в `Controller Services`:

![Controller_Services_2items](./screenshots/Controller_Services_2items.png)

### <a name="nifi_AvroReader">II.7. Controller Services: AvroReader + ConfluentEncodedSchemaReferenceReader</a>

![AvroReader_edit_1](./screenshots/AvroReader_edit_1.png)

![AvroReader_edit_2](./screenshots/AvroReader_edit_2.png)

![AvroReader_edit_3](./screenshots/AvroReader_edit_3.png)

![AvroReader_edit_4](./screenshots/AvroReader_edit_4.png)

Что мы сделали в итоге:

- в поле `Schema Access Strategy` сервиса `AvroReader` выбрали `Schema Reference Reader`
- тут же создали ещё один сервис: `ConfluentEncodedSchemaReferenceReader` (у него нет свойств, он просто отрежет 5-байтный префикс Confluent и передаст его дальше (в то, что указано в поле `Schema Registry`, в нашем случае `ConfluentSchemaRegistry`))
- прописали его в поле `Schema Reference Reader` сервиса `AvroReader`
- в поле `Schema Registry` сервиса `AvroReader` выбрали созданный ранее `ConfluentSchemaRegistry` (вот он получит id схемы у `ConfluentEncodedSchemaReferenceReader` (4 байта после 0x00) и по этому id получит схему)
- "за-Enable-или" все новые сервисы последовательно (сначала)

Теперь у нас во списке сервисов уже 4 позиции:

![Controller_Services_4items](./screenshots/Controller_Services_4items.png)

### <a name="nifi_JsonRecordSetWriter">II.8. Controller Services: JsonRecordSetWriter</a>

- `Schema Access Strategy`: `Inherit Record Schema`
- `Output Grouping`: `One Line Per Object`

Остальные поля не трогал.

![Controller_Services_5items](./screenshots/Controller_Services_5items.png)

### <a name="nifi_ConsumeKafka">II.9. Processor: ConsumeKafka + Controller Services: Kafka3ConnectionService</a>

Ну наконец-то...

Процессор `ConsumeKafkaRecord_3_0` мы не нашли, но нашли `ConsumeKafka`. В нём надо настроить `Processing Strategy: Record`, и он будет работать "record-ориентированно".

![ConsumeKafka_add](./screenshots/ConsumeKafka_add.png)

Выставляем ему свойства (правая кнопка мыши на его области в кавас, там позиция "Configure", там закладка "Properties"):

- `Processing Strategy`: `Record`
- `Record Reader`: выбираем созданный нами сервис `AvroReader`
- `Record Writer`: выбираем созданный нами сервис `JsonRecordSetWriter`
- `Group ID`: `nifi-consumer-group-1` (любое придумываем, вопрос только в том, чтобы не пересечься по оффсету с уже использованными, мы использовали уже имя `avro-consumer` в python-воркере, тут пускай будет `nifi-consumer-group-1`)
- `Auto Offset Reset`: `earliest`
- `Topics`: `demo-topic`

- `Kafka Connection Service` -> Create New Service -> `Kafka3ConnectionService`
  - `Bootstrap Servers`: `rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:9091` (мы уже успешно работали с ним выше через `kafkacat` с домашней машины)
  - `Security Protocol`: `SASL_SSL`
  - `SASL Mechanism`: `SCRAM-SHA-512`
  - `SASL Username`, `SASL Password`: креденшлы консьюмера (мы выше уже читали схемы с использованием его его креденшлов, когда настраивали кафка-кластер, и вносили их в env-файл в переменные `MY_UNAME_CONSUMER` и `MY_UPASS_CONSUMER`)
  - `SSL Context Service`: выбираем созданный нами ранее `StandardRestrictedSSLContextService`

![Kafka3ConnectionService](./screenshots/Kafka3ConnectionService.png)

![Controller_Services_6items](./screenshots/Controller_Services_6items.png)

![ConsumeKafka_edit](./screenshots/ConsumeKafka_edit.png)

![ConsumeKafka_invalid](./screenshots/ConsumeKafka_invalid.png)

Процессор готов, но он `invalid`, так как не связан с output-процессором.

### <a name="nifi_PutFile">II.10. Processor: PutFile + relationships</a>

- `Directory`: `/opt/nifi/nifi-current/data/output` (потому что `/opt/nifi/nifi-current/data` мы подключаем к контейнеру `volume`-ом)

И тянем связь `Record` от процессора `ConsumeKafka` к процессору `PutFile`:

при создании связи:

![rel_create](./screenshots/rel_create.png)

Затем идём в редактирование связей в процессоре `ConsumeKafka`:

![rel_edit_ConsumeKafka](./screenshots/rel_edit_ConsumeKafka.png)

`Terminate` для связи `parse failure`. (Это значит: когда NiFi не сможет прочитать сообщение по схеме Avro, он его просто удалит, а не заблокирует процессор).

Затем идём в редактирование связей в процессоре `PutFile`:

![rel_edit_PutFile](./screenshots/rel_edit_PutFile.png)

`Terminate` для обеих связей: `success` (файл успешно записан) и `failure` (ошибка записи, например, нет прав на папку).

### <a name="nifi_run">II.11. Запускаемся</a>

**NB: не забываем запустить Kafka-кластер в облаке (если мы его останавливали для экономии баланса).**

Теперь (если всё прошло хорошо) на процессорах нет восклицательных значков жёлтых и красных, есть только красные квадраты :) (`Stopped`)

![nifi_ready](./screenshots/nifi_ready.png)

Последовательно запускаем `ConsumeKafka` и `PutFile` (контекстное меню (правая кнопка мыши) на Процессоре, позиция `Start`).

Вот и первая ошибка. Я думаю потому, что Кафка-кластер-то я и задыл запустить :)

![err1](./screenshots/err1.png)

Запускаю кластер в облаке, стартую Процессоры NiFi.

Всё зелёненькое, но пустота.

![flow_green](./screenshots/flow_green.png)

А пустота там потому, думаю я, что мы выставили топику `политику` такую, что он удаляет сообщения по древности "4 часа".

Ну что ж: вспоминаем, что мы там понаделали выше. Идём в вирт. машину нашу в облаке и запрускаем producer.py:

```bash
yakafka@yakafka:~$ source ./.venv/bin/activate
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [1]
Message delivered to demo-topic [0]
(.venv) yakafka@yakafka:~$
```

И... В каком-то смысле всё прекрасно: пайплайн как таковой почти работает :)

![err2](./screenshots/err2.png)

```
16:34:52 UTC
ERROR
ConsumeKafka[id=e7770490-019c-1000-659d-21b8260ebfd7]
Failed to consume Kafka Records: java.lang.RuntimeException:
Failed to process Kafka message
- Caused by: org.apache.avro.AvroRuntimeException:
Not a named type:
[{"type":"record","name":"my_value","fields":[{"name":"name","type":"string"},{"name":"city","type":"string"},{"name":"age","type":"int"}]}]
```

**Что думает моя любимая ЛЛМ по этому поводу**: что у нас схема отдаётся как массив, а не объект, и AvroReader негодует.

```
Когда там стоят скобки [...], Avro считает это типом Union,
что часто вызывает ошибку "Not a named type".
...
Некоторые инструменты при загрузке схемы в Registry
автоматически обёртывают её в массив.
Avro-библиотека в NiFi очень строгая:
когда она видит [ в начале, она ищет имя типа внутри,
но не находит его там, где ожидает.
```

Что мы видим у нас:

Смотрим на пункты в нашем ридми выше, в разделе [I.8.5. Создаём Avro-схемы и отправляем/смотрим их по REST API](#schema_registry_rest):

Отправляем мы схему как объект, не как массив, смотрим:

- "3. Создаём файл `schema-value.json`"
- "4. `POST /subjects/(subject)/versions` `demo-topic-value`"

**Но получаем действительно обёрнутой в массив, смотрим:**

- "5. Получаем идентификаторы схем формата данных для ключа и значения."

```
  {
    "id": 2,
    "schema": "[{\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}],\"name\":\"my_value\",\"type\":\"record\"}]",
    "schemaType": "AVRO",
    "subject": "demo-topic-value",
    "version": 1
  }
```

**Что не так?**

Не так - аргумент `--slurpfile` при вызове `jq`.

Надо заменить его на `--rawfile`.

```
jq -n --rawfile schema_text schema-value.json \
'{
   "schemaType": "AVRO",
   "schema": $schema_text
}' | curl ...
```

Ну что ж... зальём новые версии схем.

`NiFi` (`ConsumeKafka`) подтянет последние версии после перезапуска.

### <a name="nifi_jq">II.12. Перезаливаем схемы в Registry (jq slurpfile vs. rawfile)</a>

Идём в нашу VM в облаке.

Файлы со схемами у нас уже созданы.

```bash
(.venv) yakafka@yakafka:~$ ls -lah
...
-rw-rw-r-- 1 yakafka yakafka  172 Mar 11 20:41 schema-key.json
-rw-rw-r-- 1 yakafka yakafka  234 Mar 11 20:46 schema-value.json
...
(.venv) yakafka@yakafka:~$ 
```

Отправляем новые схемы.

**Key:**

```bash
(.venv) yakafka@yakafka:~$ jq -n --rawfile schema_text schema-key.json \
'{
   "schemaType": "AVRO",
   "schema": $schema_text
}' \
| curl \
      --request POST \
      --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-key/versions' \
      --user producer:*** \
      --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
      --data "@-"
{"id":3}
```

`{"id":3}`: **Ура**.

**Value:**

```bash
(.venv) yakafka@yakafka:~$ jq -n --rawfile schema_text schema-value.json \
'{
   "schemaType": "AVRO",
   "schema": $schema_text
}' \
| curl \
      --request POST \
      --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/subjects/demo-topic-value/versions' \
      --user producer:*** \
      --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
      --data "@-"
{"id":4}
```

`{"id":4}`: **Ура**.

**Прочитаем схемы:**

```bash
(.venv) yakafka@yakafka:~$ curl -s \
    --request GET \
    --url 'https://rc1a-87h612845mnjh8l3.mdb.yandexcloud.net:443/schemas' \
    --user producer:*** \
    --header 'Accept: application/vnd.schemaregistry.v1+json' \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
| jq
[
  {
    "id": 1,
    "schema": "[{\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"sid\",\"type\":\"string\"}],\"name\":\"my_key\",\"type\":\"record\"}]",
    "schemaType": "AVRO",
    "subject": "demo-topic-key",
    "version": 1
  },
  {
    "id": 3,
    "schema": "{\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"sid\",\"type\":\"string\"}],\"name\":\"my_key\",\"type\":\"record\"}",
    "schemaType": "AVRO",
    "subject": "demo-topic-key",
    "version": 2
  },
  {
    "id": 2,
    "schema": "[{\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}],\"name\":\"my_value\",\"type\":\"record\"}]",
    "schemaType": "AVRO",
    "subject": "demo-topic-value",
    "version": 1
  },
  {
    "id": 4,
    "schema": "{\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}],\"name\":\"my_value\",\"type\":\"record\"}",
    "schemaType": "AVRO",
    "subject": "demo-topic-value",
    "version": 2
  }
]

```

**3-я и 4-я схемы без массива**.

**Три раза "Ура"**,

осталось посмотреть, возрадуется ли `ConsumeKafka`.

### <a name="nifi_success">II.13. Перезапускаем ConsumeKafka</a>

Запускаем процессоры, и отправляем ещё сообщений сонсьюмером.

```
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]
```

4 сообщения ушли, и по идее - уже по новой схеме.

Смотрим в NiFi, и там всё **уже лучше**:

![err3](./screenshots/err3.png)

```
17:52:38 UTC
ERROR
PutFile[id=e7d7e20f-019c-1000-3822-430493efece9]
Penalizing FlowFile[filename=99968f11-2ec9-4877-884f-fc2a36d2afa0]
and transferring to failure:
java.nio.file.AccessDeniedException: /opt/nifi/nifi-current/data/output
```

Почему "уже лучше"? Потому что мы дошли до ошибки в `PutFile`, то есть `ConsumeKafka` отработал норм (наверное).

Ошибка - ожидаемая... Дадим пользователю `nifi` права на запись на хостовой машине.

Для демо-проекта "прокатит", думаю, выставить 777 на директорию в вольюме:

```bash
tesla@tesla:...$ ls -lah .
...
drwxr-xr-x  2 root  root  4.0K Mar 13 12:48 nifi_data
...

tesla@tesla:...$ sudo chmod -R 777 ./nifi_data
tesla@tesla:...$ ls -lah .
...
drwxrwxrwx  2 root  root  4.0K Mar 13 12:48 nifi_data
...
```

Перезапустим `NiFi Flow`.

И отправим ещё 3 сообщения в топик воркером в облаке:

```bash
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]
```

**И всё прекрасно:**

```
tesla@tesla:...$ ls -lah ./nifi_data/output
...
-rw-r--r-- 1 tesla tesla   44 Mar 13 21:10 2fcf5978-2193-4bef-ad7f-af58fa95cf1e
-rw-r--r-- 1 tesla tesla   44 Mar 13 21:06 7c6ab17e-5ef8-409c-a7bf-0e3941a551e2

tesla@tesla:...$ cat ./nifi_data/output/7c6ab17e-5ef8-409c-a7bf-0e3941a551e2
{"name":"Alice","city":"Liverpool","age":22}

tesla@tesla:...$ cat ./nifi_data/output/2fcf5978-2193-4bef-ad7f-af58fa95cf1e
{"name":"Alice","city":"Liverpool","age":22}
```

**Кроме одного:**

В топик я пишу по 2 сообщения - про Боба и про Элис, а в файлах вижу только про Элис.

**Что нам советует наша любимая на сегодня ЛЛМ-ка:**

Её объяснение (по первому пункту скорее всего криво выразилась, возможно не "все файлы", а "все файлы в одну секунду" или т.п.):

```
- По умолчанию все FlowFiles, которые выходят из Kafka, имеют одинаковое имя в атрибуте `filename` (обычно это просто UUID).
- Когда два сообщения приходят одновременно, они оба пробуют записаться в один и тот же файл.
- В настройках PutFile параметр Conflict Strategy стоит в `replace`, поэтому последний файл стирает предыдущий.
```

Её советы:

- либо в `PutFile` изменить `Conflict Strategy` на `append` (не рекомендует, например потому, что сломается структура json в файле)
- "правильный способ": Добавьте между `ConsumeKafka` и `PutFile` процессор `UpdateAttribute`
  - `Attribute`: `filename`
  - `Value`: `${filename}-${now():format('yyyyMMdd-HHmmssSSS')}.json`

Добавим процессор `UpdateAttribute`: **так интереснее**.

### <a name="nifi_UpdateAttribute">II.14. Processor: UpdateAttribute</a>

- `filename`: `${filename}-${now():format('yyyyMMdd-HHmmssSSS')}.json`

![UpdateAttribute1](./screenshots/UpdateAttribute1.png)

![UpdateAttribute2](./screenshots/UpdateAttribute2.png)

Далее протягиваем две связи, отмечаем у них `success`.

`Terminate` выставляем у `PutFile` и `ConsumeKafka` как и раньше:

- `ConsumeKafka`: `Terminate` для связи `parse failure`. (Это значит: когда NiFi не сможет прочитать сообщение по схеме Avro, он его просто удалит, а не заблокирует процессор).
- `PutFile`: `Terminate` для обеих связей: `success` (файл успешно записан) и `failure` (ошибка записи, например, нет прав на папку).

### <a name="nifi_jsonl">II.15. Запускаемся опять (JSONL)</a>

![ready2](./screenshots/ready2.png)

Запускаем Flow, а потом отправляем опять два сообщения в топик.

```bash
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]
(.venv) yakafka@yakafka:~$
```

И.... я всё равно вижу только файл со вторым сообщением: 94c2b8e7-be34-44ee-8154-b20a75f9c61b-20260313-190123766.json

```
tesla@tesla:...$ ls -lah ./nifi_data/output
...
-rw-r--r-- 1 tesla tesla   44 Mar 13 22:01 94c2b8e7-be34-44ee-8154-b20a75f9c61b-20260313-190123766.json
-rw-r--r-- 1 tesla tesla   44 Mar 13 21:27 cd5201f4-f2b3-45fc-bde9-7927defe6873

tesla@tesla:...$ cat ./nifi_data/output/94c2b8e7-be34-44ee-8154-b20a75f9c61b-20260313-190123766.json
{"name":"Alice","city":"Liverpool","age":22}
```

Отправляю ещё сколько-то пар сообщений (`produce.py` у нас в облаке отправляет при каждом запуске два сообщения - про Боба и про Элис, каждый раз одинаковые `key` и `value`), и вижу такую картину:

`Consumer` на облачной машине:

```bash
(.venv) yakafka@yakafka:~$ python consumer.py
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
^C
Получен сигнал останова. Завершаем работу...
(.venv) yakafka@yakafka:~$
```

Файлы на хостовой машине:

```bash
tesla@tesla:...$ ls -lah ./nifi_data/output
total 28K
-rw-r--r-- 1 tesla tesla  224 Mar 13 22:08 1916f0ba-c79d-44f3-bfe8-84a1282afbc1-20260313-190849167.json
...
-rw-r--r-- 1 tesla tesla   44 Mar 13 22:01 94c2b8e7-be34-44ee-8154-b20a75f9c61b-20260313-190123766.json
...

tesla@tesla:...$ cat ./nifi_data/output/1916f0ba-c79d-44f3-bfe8-84a1282afbc1-20260313-190849167.json
{"name":"Alice","city":"Liverpool","age":22}
{"name":"Alice","city":"Liverpool","age":22}
{"name":"Alice","city":"Liverpool","age":22}
{"name":"Alice","city":"Liverpool","age":22}
{"name":"Alice","city":"Liverpool","age":22}
```

**Итого на данный момент:**
- мы успешно поигрались с неймингом файлов - это хорошо];
- мы видим, что json-файлы у нас формируются по принципу JSONL - и это нас устраивает.

**Что нам не нравится:**
- отсутствие Боба в наших файлах,
- мы обрабатываем только `value`, хочется видеть и `key`.

Что делаем далее:

1. У `ConsumeKafka` поменяли `Auto Offset Reset` на `latest`

2. Посмотрел на `Provenance` у `ConsumeKafka`: там у всех событий типа `RECEIVE` всегда одна и та же партиция (2):

![partition2only](./screenshots/partition2only.png)

Есть мнение, что пока что ещё NiFi "не добрался" до партиции с Бобом... Ну может и так (но мне так не кажется).

Второе мнение - проблемы из-за того, что мы не обрабатываем ключ. Оно мне нравится больше.

3. **Озаботимся получением `key` сообщений.**

### <a name="nifi_key">II.16. ConsumeKafka: AvroReader для Ключа: Output Strategy Wrapper, Key Format Record, etc.</a>

1. Для удобства удалим все принятые файлы в контейнере

```bash
tesla@tesla:...$ rm ./nifi_data/output/*
tesla@tesla:...$ ls -lah ./nifi_data/output
total 8.0K
drwxr-xr-x 2 tesla tesla 4.0K Mar 14 08:56 .
drwxrwxrwx 3 root  root  4.0K Mar 13 21:06 ..
tesla@tesla:...$
```

2. В процессоре `ConsumeKafka` вносим изменения

- `Output Strategy`: `Use Wrapper` (было `Use Contant as Value`)
- `Group ID`: меняем на другой (`nifi-consumer-group-2`), чтобы читать топик с ноля (хотя он у нас уже пустой, по политике удаления)
- `Auto Offset Reset`: `earliest`
- `Record Reader` -> `AvroReader`
  - убедились, что в значение поля `Schema Access Strategy` выбрана стратегия, которая позволяет определить схему по сообщению (`Schema Reference Reader`)
- `Key Format`: `Record` (было `Byte Array`)
- `Key Record Reader`: `AvroReader` (тот же наш сервис, что мы создавали для `Record Reader`)

![ConsumeKafka_KeyReader](./screenshots/ConsumeKafka_KeyReader.png)

3. Запустим `produser.py` в облаке допустим три раза

(Перед этим не забываем запустить Кафка-кластер)

```bash
(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]

(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]

(.venv) yakafka@yakafka:~$ python producer.py
Message delivered to demo-topic [0]
Message delivered to demo-topic [2]

(.venv) yakafka@yakafka:~$ python consumer.py
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 1, 'sid': 'bob1'}, значение: {'name': 'Bob', 'city': 'Manchester', 'age': 33}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
Получен ключ: {'id': 2, 'sid': 'alice1'}, значение: {'name': 'Alice', 'city': 'Liverpool', 'age': 22}
^C
Получен сигнал останова. Завершаем работу...
(.venv) yakafka@yakafka:~
```

4. Запускаем NiFi Flow

![nifi_flow](./screenshots/nifi_flow.png)

5. Читаем output-файлы в контейнере

```bash
tesla@tesla:...$ cd ./nifi_data/output

tesla@tesla:...$ ls
2496f081-4644-46e5-acd0-f7f2a07e963a-20260314-073635046.json
86514fe5-d5ae-4f5e-8a63-b3ad0458ee66-20260314-073634863.json

tesla@tesla:...$ cat 86514fe5-d5ae-4f5e-8a63-b3ad0458ee66-20260314-073634863.json
{"metadata":{"topic":"demo-topic","partition":2,"offset":11,"timestamp":1773473701574},"headers":{},"key":{"id":2,"sid":"alice1"},"value":{"name":"Alice","city":"Liverpool","age":22}}
{"metadata":{"topic":"demo-topic","partition":2,"offset":12,"timestamp":1773473703895},"headers":{},"key":{"id":2,"sid":"alice1"},"value":{"name":"Alice","city":"Liverpool","age":22}}
{"metadata":{"topic":"demo-topic","partition":2,"offset":13,"timestamp":1773473706506},"headers":{},"key":{"id":2,"sid":"alice1"},"value":{"name":"Alice","city":"Liverpool","age":22}}

tesla@tesla:...$ cat 2496f081-4644-46e5-acd0-f7f2a07e963a-20260314-073635046.json
{"metadata":{"topic":"demo-topic","partition":0,"offset":14,"timestamp":1773473701428},"headers":{},"key":{"id":1,"sid":"bob1"},"value":{"name":"Bob","city":"Manchester","age":33}}
{"metadata":{"topic":"demo-topic","partition":0,"offset":15,"timestamp":1773473703852},"headers":{},"key":{"id":1,"sid":"bob1"},"value":{"name":"Bob","city":"Manchester","age":33}}
{"metadata":{"topic":"demo-topic","partition":0,"offset":16,"timestamp":1773473706467},"headers":{},"key":{"id":1,"sid":"bob1"},"value":{"name":"Bob","city":"Manchester","age":33}}
```

**УРА**

### <a name="nifi_summary">II.17. Итого</a>

- Мы в NiFi 2.8
- читаем топик Кафки из managed Кафка-кластера в облаке Яндекса,
- закрытого SSL/SASL,
- используя Avro-схемы с версионностью
- из Schema Registry в том же облаке,
- и пишем сообщения в jsonl-файлы,
- включая ключи
- и метаданные.

Для организации такого NiFi Flow нам понадобилось **3 процессора и 6 сервисов**.

**Сервисы:**

- `AvroReader 2.8.0`
- `ConfluentEncodedSchemaReferenceReader 2.8.0`
- `ConfluentSchemaRegistry 2.8.0`
- `JsonRecordSetWriter 2.8.0`
- `Kafka3ConnectionService 2.8.0`
- `StandardRestrictedSSLContextService 2.8.0`

**Процессоры:**

- `ConsumeKafka 2.8.0`
- `UpdateAttribute 2.8.0`
- `PutFile 2.8.0`

**Flow Definition:**

см. [NiFi_Flow.json](./NiFi_Flow.json)
