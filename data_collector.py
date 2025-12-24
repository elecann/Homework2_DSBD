# data_collector_service.py
import os
import threading
import time
import requests
from datetime import datetime, timedelta, timezone
import json

# --- AGGIUNTA FONDAMENTALE QUI SOTTO ---
from typing import Optional 

# Framework REST API
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel

# Librerie DB (SQLAlchemy)
from sqlalchemy import create_engine, Column, String, Integer, DateTime, Boolean
from sqlalchemy.orm import sessionmaker
from sqlalchemy.ext.declarative import declarative_base

# Librerie Scheduling
from apscheduler.schedulers.background import BackgroundScheduler

# Librerie gRPC
import grpc
import services_pb2
import services_pb2_grpc

# Kafka
from confluent_kafka import Producer

# ---------------- CONFIGURAZIONE ----------------

DB_HOST = os.getenv("DB_HOST", "data_db")
DB_PORT = os.getenv("DB_PORT", "3306")
DB_USER = os.getenv("DB_USER", "myuser2")
DB_PASS = os.getenv("DB_PASSWORD", "mypassword2")
DB_NAME = os.getenv("DB_NAME", "data_db")

UM_HOST = os.getenv("USER_MANAGER_GRPC_HOST", "user_manager_service")
UM_PORT = os.getenv("USER_MANAGER_GRPC_PORT", "18072")

OS_CLIENT_ID = os.getenv("OPEN_SKY_CLIENT_ID", "marido-api-client")
OS_CLIENT_SECRET = os.getenv("OPEN_SKY_CLIENT_SECRET", "PQw0bT1byExXYg7AJ5HhqOJgLF2fmkgL")
OS_TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_ALERT = os.getenv("KAFKA_TOPIC_ALERT", "to-alert-system")

SQLALCHEMY_DATABASE_URL = f"mysql+mysqlconnector://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

Engine = create_engine(SQLALCHEMY_DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=Engine)
Base = declarative_base()

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "linger.ms": 50,
})

def delivery_report(err, msg):
    if err:
        print(f"[Kafka] Delivery failed: {err}")

# ---------------- MODELLI DB ----------------

class Interest(Base):
    __tablename__ = "user_interests"
    email = Column(String(120), primary_key=True)
    airport_icao = Column(String(40), primary_key=True)
    last_updated = Column(DateTime, default=datetime.now)
    valore_min = Column(Integer, nullable=True)
    valore_max = Column(Integer, nullable=True)

class FlightData(Base):
    __tablename__ = "flights_data"
    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    icao24 = Column(String(20), index=True)
    callsign = Column(String(20), nullable=True)
    airport_icao = Column(String(40), index=True)
    time_stamp = Column(DateTime, default=datetime.now, index=True)
    is_arrival = Column(Boolean)

# ---------------- CIRCUIT BREAKER ----------------

class CircuitBreakerOpenException(Exception): pass

class CircuitBreaker:
    def __init__(self, failure_threshold=5, recovery_timeout=20, expected_exception=Exception):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        self.failure_count = 0
        self.state = 'CLOSED'
        self.last_failure_time = None
        self.lock = threading.Lock()

    def call(self, func, *args, **kwargs):
        with self.lock:
            if self.state == 'OPEN':
                elapsed = time.time() - (self.last_failure_time or 0)
                if elapsed > self.recovery_timeout:
                    self.state = 'HALF_OPEN'
                    print(f"[CircuitBreaker] Timeout superato. Stato -> HALF_OPEN")
                else:
                    raise CircuitBreakerOpenException("Circuito aperto.")

            try:
                result = func(*args, **kwargs)
            except self.expected_exception as e:
                self.failure_count += 1
                self.last_failure_time = time.time()
                print(f"[CircuitBreaker] Fallimento #{self.failure_count}: {e}")
                if self.failure_count >= self.failure_threshold:
                    self.state = 'OPEN'
                    print("[CircuitBreaker] Soglia raggiunta. Stato -> OPEN")
                raise
            else:
                if self.state == 'HALF_OPEN':
                    print("[CircuitBreaker] Successo in HALF_OPEN. Reset -> CLOSED")
                    self.state = 'CLOSED'
                    self.failure_count = 0
                return result

circuit_breaker = CircuitBreaker(
    failure_threshold=int(os.getenv("CB_FAILURE_THRESHOLD", "3")),
    recovery_timeout=int(os.getenv("CB_RECOVERY_TIMEOUT", "15")),
    expected_exception=requests.exceptions.RequestException
)

# ---------------- UTILITIES ----------------

def create_db_tables():
    max_retries = 10
    retry_delay = 5
    for i in range(max_retries):
        try:
            Base.metadata.create_all(bind=Engine)
            print("Tabelle del Data Collector create o già esistenti.")
            return
        except Exception as e:
            print(f"ATTESA DB: Tentativo {i+1}. Errore: {e}")
            time.sleep(retry_delay)
    print("FATALE: Impossibile connettersi al database.")

def check_user_exists_grpc(email: str):
    try:
        with grpc.insecure_channel(f'{UM_HOST}:{UM_PORT}') as channel:
            stub = services_pb2_grpc.UserManagerServiceStub(channel)
            request = services_pb2.UserRequest(email=email)
            response = stub.CheckUserExists(request, timeout=3)
            return bool(response.exists)
    except grpc.RpcError as e:
        print(f"Errore gRPC: {e}")
        return None

def get_oauth_token(client_id, client_secret):
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    data = {"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret}
    try:
        response = requests.post(OS_TOKEN_URL, headers=headers, data=data, timeout=10)
        response.raise_for_status()
        return response.json().get("access_token")
    except Exception as e:
        print(f"Errore Token: {e}")
        return None

def _fetch_url_with_token(url, token):
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(url, headers=headers, timeout=20)
    if response.status_code == 404: return []
    response.raise_for_status()
    return response.json()

def fetch_flights_from_opensky(url, token):
    try:
        return circuit_breaker.call(_fetch_url_with_token, url, token)
    except Exception as e:
        return []

def kafka_send_event(event):
    try:
        producer.produce(KAFKA_TOPIC_ALERT, json.dumps(event).encode("utf-8"), callback=delivery_report)
        producer.poll(0)
        producer.flush(timeout=1)
        print(f"[Kafka] Evento inviato: {event['type']} per {event['airport_icao']} (Count: {event['count']})")
    except Exception as e:
        print(f"[Kafka] Errore: {e}")

# ---------------- CORE LOGIC ----------------

def fetch_flights_data():
    """
    Logica Stretta:
    - Se OpenSky restituisce lista vuota -> STOP (Nessun evento inviato).
    - Se OpenSky restituisce voli -> Controllo duplicati.
    - Se trovo NUOVI voli -> Salvo e mando Kafka.
    - Se sono tutti duplicati -> STOP (Nessun evento inviato).
    """
    print(f"\n--- Job Ciclico: {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC ---")
    db = SessionLocal()

    unique_airports = db.query(Interest.airport_icao).distinct().all()
    if not unique_airports:
        print("Nessun interesse registrato.")
        db.close()
        return

    now = int(time.time())
    six_hours_ago = now - 6 * 3600

    token = get_oauth_token(OS_CLIENT_ID, OS_CLIENT_SECRET)
    if not token:
        db.close()
        return

    for (icao,) in unique_airports:
        urls = [
            (f"https://opensky-network.org/api/flights/departure?airport={icao}&begin={six_hours_ago}&end={now}", False),
            (f"https://opensky-network.org/api/flights/arrival?airport={icao}&begin={six_hours_ago}&end={now}", True)
        ]

        for url, is_arrival in urls:
            flights = fetch_flights_from_opensky(url, token)
            tipo = "ARRIVI" if is_arrival else "PARTENZE"

            # --- MODIFICA 1: Se la lista è vuota, saltiamo e basta. ---
            if not flights:
                continue

            new_saved = 0

            for flight in flights:
                icao24 = flight.get("icao24")
                ts_raw = flight.get("lastSeen") if is_arrival else flight.get("firstSeen")
                
                if not icao24 or not ts_raw:
                    continue

                time_stamp = datetime.fromtimestamp(ts_raw)

                # Anti Duplicato
                exists = db.query(FlightData).filter(
                    FlightData.icao24 == icao24,
                    FlightData.time_stamp == time_stamp,
                    FlightData.is_arrival == is_arrival
                ).first()

                if not exists:
                    db.add(FlightData(
                        icao24=icao24,
                        callsign=flight.get("callsign"),
                        airport_icao=icao,
                        time_stamp=time_stamp,
                        is_arrival=is_arrival
                    ))
                    new_saved += 1
            
            # --- MODIFICA 2: Manda a Kafka SOLO se ci sono novità ---
            if new_saved > 0:
                db.commit()
                print(f"  ==> Salvati {new_saved} NUOVI voli ({tipo}) per {icao}. Invio Kafka.")
                
                # Conteggio totale (Fonte di verità)
                count_in_window = db.query(FlightData).filter(
                    FlightData.airport_icao == icao,
                    FlightData.is_arrival == is_arrival,
                    FlightData.time_stamp >= datetime.fromtimestamp(six_hours_ago),
                    FlightData.time_stamp <= datetime.fromtimestamp(now)
                ).count()

                base_event = {
                    "type": "FLIGHTS_SAVED",
                    "airport_icao": icao,
                    "is_arrival": is_arrival,
                    "count": count_in_window,
                    "new_flights": new_saved,
                    "window_begin": six_hours_ago,
                    "window_end": now,
                    "ts_utc": datetime.now(timezone.utc).isoformat(),
                }

                interested_users = db.query(Interest).filter(Interest.airport_icao == icao).all()
                for user in interested_users:
                    user_event = base_event.copy()
                    user_event['email'] = user.email
                    user_event['valore_min'] = user.valore_min
                    user_event['valore_max'] = user.valore_max
                    kafka_send_event(user_event)
            
            else:
                # new_saved == 0: Nessun volo nuovo
                pass

    db.close()
    print("--- Job Completato ---")

# ---------------- API FASTAPI ----------------

app = FastAPI()
scheduler = BackgroundScheduler()

class InterestCreate(BaseModel):
    email: str
    airport_icao: str
    valore_min: Optional[int] = None
    valore_max: Optional[int] = None

class ThresholdUpdate(BaseModel):
    valore_min: Optional[int] = None
    valore_max: Optional[int] = None

@app.on_event("startup")
def startup_event():
    create_db_tables()
    scheduler.add_job(fetch_flights_data, 'date', run_date=datetime.now(timezone.utc) + timedelta(seconds=5))
    scheduler.add_job(fetch_flights_data, 'interval', seconds=60)
    scheduler.start()
    print("Scheduler avviato.")

@app.post("/interests", status_code=201)
def add_interest(item: InterestCreate):
    exists = check_user_exists_grpc(item.email)
    if exists is None: raise HTTPException(503, "User Manager Down")
    if not exists: raise HTTPException(404, "Utente non trovato")

    db = SessionLocal()
    new_int = Interest(
        email=item.email, airport_icao=item.airport_icao,
        last_updated=datetime.now(),
        valore_max=item.valore_max, valore_min=item.valore_min
    )
    db.merge(new_int)
    db.commit()
    db.close()
    return {"message": "Interesse aggiunto"}

@app.delete("/interests/{email}", status_code=200)
def delete_interest(email: str):
    db = SessionLocal()
    deleted = db.query(Interest).filter(Interest.email == email).delete()
    db.commit()
    db.close()
    if deleted == 0: raise HTTPException(404, "Nessun interesse")
    return {"message": "Cancellato"}

@app.get("/flights/latest/{airport_icao}")
def get_latest_flight(airport_icao: str):
    db = SessionLocal()
    latest_arr = db.query(FlightData).filter(FlightData.airport_icao == airport_icao, FlightData.is_arrival == True).order_by(FlightData.time_stamp.desc()).first()
    latest_dep = db.query(FlightData).filter(FlightData.airport_icao == airport_icao, FlightData.is_arrival == False).order_by(FlightData.time_stamp.desc()).first()
    db.close()
    if not latest_arr and not latest_dep: raise HTTPException(404, "Nessun dato")
    
    return {
        "airport": airport_icao,
        "latest_arrival": latest_arr.time_stamp if latest_arr else None,
        "latest_departure": latest_dep.time_stamp if latest_dep else None
    }

@app.get("/flights/average/{airport_icao}")
def get_average_flights(airport_icao: str, days: int = 7):
    db = SessionLocal()
    start = datetime.now(timezone.utc) - timedelta(days=days)
    total = db.query(FlightData).filter(FlightData.airport_icao == airport_icao, FlightData.time_stamp >= start).count()
    db.close()
    return {"airport": airport_icao, "average": round(total/days, 2)}

@app.put("/interests/{email}/{airport_icao}/thresholds")
def update_thresholds(email: str, airport_icao: str, body: ThresholdUpdate):
    db = SessionLocal()
    interest = db.query(Interest).filter(Interest.email == email, Interest.airport_icao == airport_icao).first()
    if not interest:
        db.close()
        raise HTTPException(404, "Interesse non trovato")
    if body.valore_min is not None: interest.valore_min = body.valore_min
    if body.valore_max is not None: interest.valore_max = body.valore_max
    db.commit()
    db.close()
    return {"message": "Aggiornato"}

@app.get("/")
def read_root():
    return {"service": "Data Collector", "status": "Running"}