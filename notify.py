from confluent_kafka import Consumer
import json
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

# ---------------- Kafka config ----------------

consumer_config = {
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'notify-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000
}

consumer = Consumer(consumer_config)
consumer.subscribe(['to-notifier'])

print("[Notify] Started...")

SMTP_SERVER = 'smtp.gmail.com'      
SMTP_PORT = 587                    
EMAIL_ADDRESS = 'idoneacannata@gmail.com'  
EMAIL_PASSWORD = 'hoyo nezq uxsr nzzf'  

def send_email(to_email, subject, condition):
    try:
        msg = MIMEMultipart()
        msg['From'] = EMAIL_ADDRESS
        msg['To'] = to_email
        msg['Subject'] = subject

        body = f"""
Gentile utente,

Ti informiamo che i criteri di monitoraggio per il tuo aeroporto di interesse sono stati violati.

Dettagli: {condition}

Cordiali saluti,
Cannata e Idonea
"""
        msg.attach(MIMEText(body, 'plain'))

        server = smtplib.SMTP(SMTP_SERVER, SMTP_PORT)
        server.starttls()
        server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
        server.send_message(msg)
        server.quit()

        print(f"[Notify] Email inviata a {to_email}")

    except Exception as e:
        print(f"[Notify] Errore invio email a {to_email}: {e}")


while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue
    if msg.error():
        print(f"[Notify] Consumer error: {msg.error()}")
        continue

    data = json.loads(msg.value().decode('utf-8'))

   
    email = data['email']
    subject = data['subject']
    condition = data['condizione']
    
    send_email(email, subject, condition)