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
Чтобы подключиться к кластеру из интернета, включите публичный доступ к кластеру при его создании.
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
