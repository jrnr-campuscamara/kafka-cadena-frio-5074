# Kafka cadena de frío – FríoSur Logística

**Módulo 5074 – Sistemas de Big Data** · Curso de Especialización en IA y Big Data
**Autor:** Jose Raimundo Nieves Rosa

Prototipo de ingestión de telemetría en *streaming* con **Apache Kafka 4.0 en modo KRaft** (sin ZooKeeper) sobre Docker. Sustituye la ingesta batch de ficheros CSV en HDFS: desacopla la ingestión, garantiza el orden cronológico por vehículo y escala el consumo de alertas con semántica *at-least-once*.

---

## 1. Requisitos

- Docker Desktop (o Docker Engine + Docker Compose v2)
- Python 3.10 o superior (probado con Python 3.13 en Windows 11)
- Librería cliente `kafka-python` ≥ 2.2 (ver apartado 5)
- Git

## 2. Estructura del repositorio

```
kafka-cadena-frio-5074/
├── docker-compose.yml          # Broker Kafka 4.0 KRaft (broker + controller)
├── requirements.txt            # Dependencias de Python
├── README.md
├── src/
│   ├── productor_frio.py       # Simula 4 camiones: 60 eventos JSON con clave = vehiculo
│   └── consumidor_alertas.py   # Consumer Group con commit manual (at-least-once)
└── evidencias/
    ├── E1_topic_describe.txt
    ├── E2_productor_salida.txt
    ├── E3A_group_antes_fallo.txt
    ├── E3B_group_despues_fallo.txt
    └── alertas_detectadas.log
```

## 3. Cómo reproducir el entorno

> Los comandos están escritos en una sola línea para que funcionen en PowerShell (Windows) y en bash (Linux/Mac).

**3.1. Arrancar Kafka y comprobar el arranque**

```bash
docker compose up -d
docker logs kafka
```

En los logs debe aparecer `Kafka Server started` y ningún `ERROR`.

**3.2. Crear el topic con 3 particiones**

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-frio --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic telemetria-frio
```

**3.3. Entorno virtual de Python**

```bash
python -m venv venv
venv\Scripts\activate          # Windows (en Linux/Mac: source venv/bin/activate)
pip install -r requirements.txt
```

En PowerShell, si la activación da error de *ejecución de scripts deshabilitada*: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

**3.4. Prueba en caliente (3 terminales con el venv activado)**

| Terminal | Comando |
|---|---|
| A | `python src/consumidor_alertas.py` |
| B | `python src/consumidor_alertas.py` |
| C | `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group grupo-alertas-frio` |
| C | `python -u src/productor_frio.py` |

Cuando el productor va por el mensaje 25–30 se detiene con `Ctrl + C` el consumidor que tiene 2 particiones. Cuando el productor termina, se repite el `--describe` del grupo en la terminal C.

## 4. Resultados de las pruebas

| Evidencia | Resultado |
|---|---|
| **E1** | `telemetria-frio` con `PartitionCount: 3` y `ReplicationFactor: 1`. El broker 1 es líder de las particiones 0, 1 y 2, e `Isr = Replicas`. |
| **E2** | 60 eventos con `acks="all"` y 8 anomalías (2 por camión). Particionado determinista: **CAM-01 → 2**, **CAM-02 → 1**, **CAM-03 → 0**, **CAM-04 → 1**. CAM-02 y CAM-04 comparten la partición 1 (4 claves sobre 3 particiones), por eso esa partición recibe el doble de mensajes. |
| **E3-A** | Antes del fallo: el consumidor `73ceeddd` tiene las particiones 0 y 1, y el `ebc10354` la 2 (reparto 2 + 1). |
| **E3-B** | Después del fallo: un único `CONSUMER-ID` (`ebc10354`) tiene las 3 particiones. `CURRENT-OFFSET = LOG-END-OFFSET` (15 / 30 / 15 = 60 mensajes) y **`LAG = 0`** en todas: el superviviente retomó las particiones del consumidor caído desde su último commit y no quedó ningún mensaje pendiente. |
| **E4** | **8 anomalías emitidas = 8 alertas registradas**, sin duplicados (los 8 pares partición + offset son distintos) y con cada línea coincidente con la salida del productor. **Cero pérdidas.** |

**Interpretación de las columnas del grupo de consumidores:**
- `LOG-END-OFFSET`: offset del siguiente mensaje que se escribirá en la partición (equivale al número de mensajes que contiene).
- `CURRENT-OFFSET`: último offset confirmado por el grupo con `commit()`. Es el punto desde el que continuaría cualquier miembro del grupo.
- `LAG = LOG-END-OFFSET − CURRENT-OFFSET`: mensajes pendientes de procesar.

Sobre las horas del log: la primera columna está en hora local (UTC+1) y `timestamp_iso` en UTC (`Z`). Son el mismo instante. La alerta se registra en el mismo segundo en que se genera la lectura, frente a las horas de retraso del proceso batch anterior.

## 5. Incidencias y decisiones técnicas

1. **Librería `kafka-python` en lugar de `kafka-python-ng`.** Con `kafka-python-ng 2.2.3` y Python 3.13, el consumidor fallaba al cerrarse una conexión (`ValueError: Invalid file descriptor: -1` en `selectors.py`). Se sustituye por `kafka-python` ≥ 2.2, la librería original mantenida de nuevo, que tiene la misma API (`from kafka import KafkaProducer, KafkaConsumer`). El aviso `DeprecationWarning` sobre los deserializadores con `lambda` no afecta al funcionamiento.
2. **Autocreación de topics desactivada** (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`). Por defecto, Kafka crea automáticamente cualquier topic que pida un cliente, con `num.partitions = 1`. Durante las pruebas, unos consumidores arrancados antes del `--create` recrearon `telemetria-frio` con **una sola partición**, lo que impedía repartir la carga en el Consumer Group. Al desactivar la autocreación, el topic solo puede crearse de forma explícita, con 3 particiones.
3. **Número exacto de anomalías.** Las posiciones anómalas se eligen antes del bucle (2 por camión con `random.sample`). Así se garantizan 8 anomalías repartidas entre los 4 vehículos, en lugar de depender de una probabilidad.
4. **Commit después de persistir.** El consumidor escribe la alerta en el log (`open(..., "a")` + `flush()`) y solo después ejecuta `consumer.commit()`. Si cae entre la escritura y el commit, el mensaje se vuelve a leer: puede haber un duplicado, pero nunca una pérdida (*at-least-once*).

## 6. Análisis arquitectónico

### 6.1. HDFS frente a Kafka: el *Small Files Problem*

El NameNode de HDFS mantiene **en memoria** los metadatos de todos los ficheros y bloques del sistema [2]. En la arquitectura anterior, cada camión generaba un CSV por minuto, así que el número de objetos crecía sin límite aunque cada fichero ocupara solo unos KB: la memoria del NameNode se agotaba por la *cantidad* de ficheros, no por su tamaño.

Kafka no crea un fichero por evento. Cada partición es un **log de solo añadir** (*append-only*) en el que los mensajes se escriben uno detrás de otro y se identifican por su offset [1]. El log se divide en segmentos que no se cierran hasta alcanzar `log.segment.bytes` (1 GB por defecto, como se ve en el log de arranque). Toda la telemetría de la flota queda así en unos pocos ficheros grandes, y el NameNode deja de recibir una avalancha de pequeños ficheros. Kafka actúa además como amortiguador: en la siguiente fase, Spark podrá agrupar muchos eventos y escribir en HDFS pocos ficheros Parquet de gran tamaño. Las alertas, por su parte, se procesan en el momento en que llega cada evento, sin esperar al lote batch.

### 6.2. Claves y paralelismo

**Sin el parámetro `key`**, el productor no tendría un criterio fijo de partición y repartiría los eventos de cada camión entre las 3 particiones (round-robin, aleatorio o *sticky* según el cliente). Kafka **solo garantiza el orden dentro de una partición** [1], y cada partición la procesa un consumidor distinto a su propio ritmo. Las lecturas de CAM-01 podrían procesarse desordenadas: por ejemplo, una lectura antigua de -15 °C después de otra posterior de -20 °C, lo que daría un estado falso del vehículo. Con la clave, `hash(vehiculo) % 3` envía siempre cada camión a la misma partición (E2), y se conserva su orden cronológico.

**Una 4.ª instancia con 3 particiones** quedaría **ociosa**: en un Consumer Group, cada partición se asigna a un único miembro, así que el cuarto consumidor no recibiría ninguna partición. No aporta más rendimiento, pero sí funciona como **reserva en caliente** (*hot standby*): si cae otro miembro, el rebalance le asigna sus particiones, como hizo el superviviente en la prueba E3-B. Para escalar de verdad a 4 consumidores activos habría que aumentar el número de particiones. Hay que tener en cuenta que eso cambia la correspondencia clave → partición para los mensajes nuevos.

### 6.3. Puente hacia Apache Spark: listeners

Al conectarse, un cliente recibe del broker la dirección anunciada en `KAFKA_ADVERTISED_LISTENERS` y se reconecta a ella. Con `PLAINTEXT://localhost:9092`, un contenedor de Spark intentaría conectarse a `localhost`, es decir, **a sí mismo**, y fallaría. Hace falta un listener por cada red, con nombres distintos y puertos internos distintos:

```yaml
    ports:
      - "9092:19092"   # el 9092 del anfitrión va al listener EXTERNAL
    environment:
      KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:19092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

El cambio exacto en `KAFKA_ADVERTISED_LISTENERS` es pasar de `PLAINTEXT://localhost:9092` a **`INTERNAL://kafka:9092,EXTERNAL://localhost:9092`**. Los scripts de Python del anfitrión siguen usando `localhost:9092`, y Spark, dentro de la red Docker, usa `kafka.bootstrap.servers = kafka:9092`, que se resuelve gracias a `hostname: kafka`.

## 7. Referencias

[1] Apache Software Foundation, "Apache Kafka Documentation," *Apache Kafka*. [En línea]. Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, "HDFS Architecture Guide," *Apache Hadoop Documentation*. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

[3] D. Powers *et al.*, "kafka-python Documentation," *Read the Docs*. [En línea]. Disponible en: https://kafka-python.readthedocs.io/

[4] Apache Software Foundation, "apache/kafka – Docker Official Image," *Docker Hub*. [En línea]. Disponible en: https://hub.docker.com/r/apache/kafka
