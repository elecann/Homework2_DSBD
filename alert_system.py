from confluent_kafka import Consumer, Producer
import json
from datetime import datetime, timezone

# ---------------- Kafka config ----------------

consumer_config = {
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'alert-system-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,   
    'auto.commit.interval.ms': 5000
}

producer_config = {
    'bootstrap.servers': 'kafka:9092'
}

consumer = Consumer(consumer_config)
producer = Producer(producer_config)

TOPIC_IN = 'to-alert-system'
TOPIC_OUT = 'to-notifier'

consumer.subscribe([TOPIC_IN])


def delivery_report(err, msg):
    if err:
        print(f"[AlertSystem] Delivery failed: {err}")
    else:
        print(f"[AlertSystem] Message sent to {msg.topic()} offset={msg.offset()}")


print("[AlertSystem] Started...")

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue
    if msg.error():
        print(f"[AlertSystem] Consumer error: {msg.error()}")
        continue

   
    event = json.loads(msg.value().decode('utf-8'))
    print(f"[AlertSystem] Ricevuto evento: {event}")

    # Recuperiamo l'email che arriva dal Data Collector
    user_email = event.get('email')
    high_value= event.get('valore_max')
    low_value = event.get('valore_min')
    count = event.get('count', 0)
    icao=event.get('airport_icao')
    if not user_email:
        print("[AlertSystem] Evento senza email destinatario. Ignoro.")
        continue

    alert_triggered = False
    dettagli_text = ""
    #le soglie evitano il reset se non viene modificato il valore importate precedentemente
    # soglia superiore
    if high_value is not None :
        if count > high_value:
            alert_triggered = True
            dettagli_text = (
                f"Soglia massima superata: Rilevati {count} "
                f"(limite impostato: {high_value})"
            )

    # soglia inferiore 
    elif low_value is not None:
        if count < low_value:
            alert_triggered = True
            dettagli_text = (
                f"Soglia minima superata: Rilevati {count} "
                f"(limite impostato: {low_value})"
            )


# Invio al notifier solo se una condizione è vera 
    if alert_triggered:
        print(f"[AlertSystem] Triggered alert per {user_email} su {icao}: {dettagli_text}")
        
        notification = {
            "email": user_email,   
            "subject": f"Alert Aeroporto {event['airport_icao']}",
            "condizione": dettagli_text,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        producer.produce(
            TOPIC_OUT,
            json.dumps(notification).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(0)
    else:
        print(f"[AlertSystem] Valori nella norma per {user_email} su {icao} ({count}).")
