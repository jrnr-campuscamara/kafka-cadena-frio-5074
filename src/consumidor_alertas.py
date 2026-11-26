import json
from datetime import datetime

from kafka import KafkaConsumer

TOPIC = "telemetria-frio"
GRUPO = "grupo-alertas-frio"
UMBRAL = -18.0
FICHERO_LOG = "evidencias/alertas_detectadas.log"

# 1. Conexión y suscripción dentro del Consumer Group
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id=GRUPO,
    auto_offset_reset="earliest",   # si el grupo no tiene offsets guardados, empieza desde el principio
    enable_auto_commit=False,       # el commit lo hacemos nosotros a mano
    key_deserializer=lambda k: k.decode("utf-8") if k else None,   # bytes -> texto
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),     # bytes -> JSON -> dict
)

print(f"Consumidor escuchando '{TOPIC}' en el grupo '{GRUPO}' (Ctrl+C para detener)")

try:
    for msg in consumer:
        evento = msg.value
        temp = evento["temp_c"]

        # 2. Traza de cada mensaje recibido
        print(f"particion={msg.partition} | offset={msg.offset} | "
              f"vehiculo={msg.key} | temp={temp:6.2f} C")

        # 3. Si hay alerta: aviso en pantalla y guardar en el fichero
        if temp > UMBRAL:
            print("!" * 60)
            print(f"!!! ALERTA CADENA DE FRIO: {msg.key} a {temp} C "
                  f"(particion {msg.partition}, offset {msg.offset})")
            print("!" * 60)

            linea = (f"{datetime.now().isoformat(timespec='seconds')} | "
                     f"particion={msg.partition} | offset={msg.offset} | "
                     f"vehiculo={evento['vehiculo']} | temp_c={temp} | "
                     f"lat={evento['lat']} | lon={evento['lon']} | "
                     f"timestamp_iso={evento['timestamp_iso']}\n")

            with open(FICHERO_LOG, "a", encoding="utf-8") as f:   # "a" = append (añadir al final)
                f.write(linea)
                f.flush()                                         # forzar la escritura en disco

        # 4. Commit DESPUÉS de procesar y guardar -> at-least-once
        consumer.commit()

except KeyboardInterrupt:
    print("\nConsumidor detenido por el usuario.")
finally:
    consumer.close()   # avisa a Kafka de que salimos del grupo -> rebalance rápido