from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware # <--- 新增引用
from pydantic import BaseModel
from kafka import KafkaProducer
import json
import redis
import time

app = FastAPI()

# --- 核心修改：配置跨域 (CORS) ---
# 允许任何来源的网页访问你的后端，解决 "Access-Control-Allow-Origin" 报错
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # 允许所有地址
    allow_credentials=True,
    allow_methods=["*"],  # 允许所有方法 (POST, GET)
    allow_headers=["*"],
)
# -----------------------------

# 配置
KAFKA_SERVER = ['localhost:9092'] 
REDIS_HOST = 'localhost'
REDIS_PORT = 6379

# 连接 Redis
try:
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
except Exception as e:
    print(f"Redis连接失败: {e}")

# 连接 Kafka
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
except Exception as e:
    print(f"Kafka连接失败: {e}")

class ChatRequest(BaseModel):
    user_id: str
    message: str

@app.post("/api/chat")
async def chat(request: ChatRequest):
    # 生成任务ID
    task_id = f"task_{request.user_id}_{int(time.time())}"
    payload = {
        "task_id": task_id,
        "user_id": request.user_id,
        "prompt": request.message
    }
    # 发送给 Kafka
    try:
        producer.send('llm_queue', payload)
        return {"status": "queued", "task_id": task_id}
    except Exception as e:
        return {"status": "error", "detail": str(e)}

@app.get("/api/result/{task_id}")
async def get_result(task_id: str):
    result = redis_client.get(f"result:{task_id}")
    if result:
        return {"status": "finished", "data": result}
    else:
        return {"status": "processing"}