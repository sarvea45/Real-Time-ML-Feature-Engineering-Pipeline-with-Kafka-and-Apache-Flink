import os
import json
import asyncio
import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from kafka import KafkaConsumer

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'kafka:9092')
FEATURE_STORE_TOPIC = os.environ.get('FEATURE_STORE_TOPIC', 'feature-store')
FLINK_URL = 'http://flink-jobmanager:8081'

app = FastAPI()
app.mount("/static", StaticFiles(directory="static"), name="static")

clients = []
feature_cache = {}

async def flink_metrics_task():
    async with httpx.AsyncClient() as client:
        while True:
            try:
                jobs_resp = await client.get(f"{FLINK_URL}/jobs", timeout=2.0)
                if jobs_resp.status_code == 200:
                    jobs = jobs_resp.json().get('jobs', [])
                    running_job = next((j for j in jobs if j['status'] == 'RUNNING'), None)
                    
                    if running_job:
                        job_id = running_job['id']
                        job_details = await client.get(f"{FLINK_URL}/jobs/{job_id}", timeout=2.0)
                        if job_details.status_code == 200:
                            vertices = job_details.json().get('vertices', [])
                            
                            late_dropped = 0
                            watermarks = []
                            
                            for v in vertices:
                                v_id = v['id']
                                try:
                                    metrics_resp = await client.get(f"{FLINK_URL}/jobs/{job_id}/vertices/{v_id}/metrics?get=numLateRecordsDropped,currentOutputWatermark", timeout=1.0)
                                    if metrics_resp.status_code == 200:
                                        metrics = metrics_resp.json()
                                        for m in metrics:
                                            if m['id'] == 'numLateRecordsDropped':
                                                late_dropped += int(m['value'])
                                            if m['id'] == 'currentOutputWatermark':
                                                wm = int(m['value'])
                                                if wm > 0:
                                                    watermarks.append(wm)
                                except:
                                    pass
                            
                            current_wm = max(watermarks) if watermarks else 0
                            
                            metrics_msg = {
                                "type": "flink_metrics",
                                "numLateRecordsDropped": late_dropped,
                                "currentWatermark": current_wm,
                                "timestamp": asyncio.get_event_loop().time()
                            }
                            
                            await broadcast(metrics_msg)
            except Exception as e:
                print("Error fetching Flink metrics:", e)
            
            await asyncio.sleep(5)

async def kafka_consumer_task():
    loop = asyncio.get_event_loop()
    def consume():
        while True:
            try:
                consumer = KafkaConsumer(
                    FEATURE_STORE_TOPIC,
                    bootstrap_servers=[KAFKA_BROKER],
                    auto_offset_reset='earliest',
                    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
                )
                print("Connected to Kafka. Consuming feature store...")
                for msg in consumer:
                    feature = msg.value
                    entity_id = feature.get('entity_id')
                    if entity_id not in feature_cache:
                        feature_cache[entity_id] = {}
                    feature_cache[entity_id][feature['feature_name']] = feature
                    
                    update_msg = {
                        "type": "feature_update",
                        "data": feature
                    }
                    asyncio.run_coroutine_threadsafe(broadcast(update_msg), loop)
            except Exception as e:
                print("Kafka Consumer Error:", e)
                time.sleep(5)

    await loop.run_in_executor(None, consume)

async def broadcast(message: dict):
    disconnected = []
    for ws in clients:
        try:
            await ws.send_json(message)
        except Exception:
            disconnected.append(ws)
    for ws in disconnected:
        clients.remove(ws)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(kafka_consumer_task())
    asyncio.create_task(flink_metrics_task())

@app.get("/")
async def root():
    return FileResponse("static/index.html")

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.append(websocket)
    for entity_features in feature_cache.values():
        for feature in entity_features.values():
            await websocket.send_json({"type": "feature_update", "data": feature})
            
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        clients.remove(websocket)
