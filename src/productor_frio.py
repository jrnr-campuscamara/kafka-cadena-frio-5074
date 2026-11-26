import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

TOPIC = "telemetria-frio"
NUM_EVENTOS = 60
PAUSA_SEG = 0.5
UMBRAL = -18.0

# Posición base de cada camión (para que el GPS tenga sentido)
VEHICULOS = {
    "CAM-01": (37.3891, -5.9845),   # Sevilla
    "CAM-02": (36.7213, -4.4214),   # Málaga
    "CAM-03": (37.1773, -3.5986),   # Granada
    "CAM-04": (36.5271, -6.2886),   # Cádiz
}
nombres = list(VEHICULOS.keys())

# 1. Conexión con Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    acks="all",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# 2. Decidir ANTES del bucle qué eventos serán anómalos (2 por camión = 8)
indices_anomalos = set()
for v in range(len(nombres)):
    indices_anomalos.update(random.sample(range(v, NUM_EVENTOS, len(nombres)), 2))

contador_anomalias = 0

# 3. Bucle de envío
for i in range(NUM_EVENTOS):
    vehiculo = nombres[i % len(nombres)]
    lat_base, lon_base = VEHICULOS[vehiculo]

    if i in indices_anomalos:
        temp = round(random.uniform(-17.5, -14.0), 2)   # rotura de cadena de frío
    else:
        temp = round(random.uniform(-22.0, -18.5), 2)   # temperatura correcta

    evento = {
        "vehiculo": vehiculo,
        "temp_c": temp,
        "lat": round(lat_base + random.uniform(-0.01, 0.01), 4),
        "lon": round(lon_base + random.uniform(-0.01, 0.01), 4),
        "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    futuro = producer.send(TOPIC, key=vehiculo, value=evento)
    metadata = futuro.get(timeout=10)

    marca = ""
    if temp > UMBRAL:
        contador_anomalias += 1
        marca = "  <-- ANOMALIA"

    print(f"[{i+1:02d}] {vehiculo} | temp={temp:6.2f} C | "
          f"particion={metadata.partition} | offset={metadata.offset}{marca}")

    time.sleep(PAUSA_SEG)

producer.flush()
producer.close()

# 4. Resumen final
print("-" * 60)
print(f"Eventos enviados: {NUM_EVENTOS}")
print(f"Anomalias emitidas (temp_c > {UMBRAL}): {contador_anomalias}")