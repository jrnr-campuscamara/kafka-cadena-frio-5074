# Kafka cadena de frío – FríoSur Logística (Módulo 5074)

Prototipo de ingestión de telemetría en streaming con Apache Kafka 4.0 (KRaft)
sobre Docker, que sustituye la ingesta batch de ficheros CSV en HDFS.

## Requisitos
- Docker Desktop
- Python 3.10+
- (completa)

## Cómo reproducir el entorno
1. Arrancar Kafka:
   ```
   docker compose up -d
   ```
2. Crear el topic:
   ```
   (comando --create)
   ```
3. Crear el entorno virtual e instalar dependencias:
   ```
   (comandos venv y pip)
   ```
4. Ejecutar dos consumidores y el productor:
   ```
   (comandos)
   ```

## Estructura del repositorio
(lista de ficheros y qué contiene cada uno)

## Incidencias y decisiones técnicas
- Cambio de librería: (explica el error de kafka-python-ng con Python 3.13)
- Autocreación de topics desactivada: (explica lo del topic de 1 partición)

## Resultados de las pruebas
- E1: (qué demuestra)
- E2: (qué partición recibió cada camión)
- E3-A / E3-B: (reparto antes y después, LAG = 0)
- E4: 8 anomalías emitidas = 8 alertas registradas, sin duplicados

## Análisis arquitectónico
### 1. HDFS frente a Kafka
(tu respuesta)

### 2. Claves y paralelismo
(tu respuesta)

### 3. Puente hacia Apache Spark
(tu respuesta)

## Referencias
[1] Apache Software Foundation, "Apache Kafka Documentation," Apache Kafka. [En línea]. Disponible en: https://kafka.apache.org/documentation/
[2] Apache Software Foundation, "HDFS Architecture Guide," Apache Hadoop Documentation. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html