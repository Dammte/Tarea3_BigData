import time
import json
import random
from kafka import KafkaProducer

AEROPUERTOS = ['SKBO', 'SKMD', 'SKRG', 'SKCL', 'SKBQ', 'SKSP', 'SKPE', 'SKUC', 'SKCC', 'SKSM']
EMPRESAS = ['Avianca', 'LATAM', 'Wingo', 'EasyFly', 'Satena', 'Copa', 'American', 'Delta']
TIPOS_VUELO = ['S', 'M', 'I']
TRAFICO = ['N', 'I']
TIPOS_OPERACION = ['SALIDA', 'LLEGADA']

def generar_operacion():
    origen = random.choice(AEROPUERTOS)
    destino = random.choice([a for a in AEROPUERTOS if a != origen])
    return {
        "anio": 2025,
        "mes": random.randint(1, 12),
        "aeropuerto_operacion": origen,
        "origen": origen,
        "destino": destino,
        "empresa": random.choice(EMPRESAS),
        "explotador": random.choice(EMPRESAS),
        "tipo_vuelo": random.choice(TIPOS_VUELO),
        "trafico": random.choice(TRAFICO),
        "tipo_operacion": random.choice(TIPOS_OPERACION),
        "totaloperaciones": random.randint(1, 20),
        "timestamp": int(time.time())
    }

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Productor iniciado. Enviando operaciones aereas en tiempo real...")
print("-" * 50)

contador = 0
while True:
    operacion = generar_operacion()
    producer.send('operaciones_aereas', value=operacion)
    contador += 1
    print(f"[{contador}] Enviado: {operacion['origen']} -> {operacion['destino']} | "
          f"{operacion['empresa']} | {operacion['tipo_operacion']} | "
          f"Ops: {operacion['totaloperaciones']}")
    time.sleep(1)