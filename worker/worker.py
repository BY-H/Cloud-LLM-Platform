from kafka import KafkaConsumer
import requests
import redis
import json
import time

# --- 配置区域 ---
# 这里改成了 0.5B 模型
MODEL_NAME = "qwen2.5:0.5b" 
OLLAMA_API_URL = "http://localhost:11434/api/generate"

# 连接配置
KAFKA_TOPIC = 'llm_queue'
KAFKA_SERVER = ['localhost:9092']
REDIS_HOST = 'localhost'
REDIS_PORT = 6379

def start_worker():
    # 1. 连接 Redis
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        redis_client.ping() # 测试连接
        print("✅ Redis 连接成功")
    except Exception as e:
        print(f"❌ Redis 连接失败: {e}")
        return

    # 2. 连接 Kafka
    print("⏳ 正在连接 Kafka...")
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_SERVER,
            group_id='llm_worker_group',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print(f"✅ Kafka 连接成功，Worker 已启动！正在监听模型: {MODEL_NAME}")
    except Exception as e:
        print(f"❌ Kafka 连接失败 (请检查 docker 是否启动): {e}")
        return

    # 3. 循环处理任务
    for msg in consumer:
        data = msg.value
        task_id = data.get('task_id')
        prompt = data.get('prompt')
        
        if not task_id or not prompt:
            continue

        print(f"\n📨 收到任务: {task_id}")
        print(f"❓ 问题: {prompt}")
        
        start_time = time.time()
        
        # 调用 Ollama (0.5B 模型)
        try:
            # 构造请求给 Ollama
            payload = {
                "model": MODEL_NAME, 
                "prompt": prompt, 
                "stream": False 
            }
            
            response = requests.post(OLLAMA_API_URL, json=payload)
            
            if response.status_code == 200:
                result_json = response.json()
                ai_answer = result_json.get("response", "")
                # 如果 0.5B 回答太简单，可能包含 done 字段，忽略即可
            else:
                ai_answer = f"模型报错: HTTP {response.status_code}"
                
        except Exception as e:
            ai_answer = f"推理服务连接失败: {str(e)}"
            print(f"❌ 调用 Ollama 出错: {e}")

        duration = time.time() - start_time
        print(f"💡 回答: {ai_answer[:50]}...") # 只打印前50个字避免刷屏
        print(f"⏱️ 耗时: {duration:.2f}秒")

        # 结果存入 Redis
        redis_client.set(f"result:{task_id}", ai_answer, ex=3600)
        print(f"✅ 结果已存入 Redis (Key: result:{task_id})")

if __name__ == "__main__":
    start_worker()