import os
os.environ['HF_ENDPOINT'] = 'https://hf-mirror.com'
from kafka import KafkaConsumer
import requests
import redis
import json
import time
# --- 新增引用 ---
import chromadb
from chromadb.utils import embedding_functions

# --- 配置 ---
MODEL_NAME = "qwen2.5:0.5b" 
OLLAMA_API_URL = "http://localhost:11434/api/generate"
KAFKA_TOPIC = 'llm_queue'
KAFKA_SERVER = ['localhost:9092']
REDIS_HOST = 'localhost'
REDIS_PORT = 6379

# --- RAG 初始化 ---
print("📚 正在加载向量知识库...")
chroma_client = chromadb.PersistentClient(path="./data/chroma_db") # 读取刚才生成的数据
emb_fn = embedding_functions.SentenceTransformerEmbeddingFunction(model_name="all-MiniLM-L6-v2")
collection = chroma_client.get_collection(name="course_knowledge", embedding_function=emb_fn)
print("✅ 知识库加载完毕")

def start_worker():
    # 连接 Redis
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    except Exception as e:
        print(f"❌ Redis 连接失败: {e}")
        return

    # 连接 Kafka
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_SERVER,
            group_id='rag_worker_group_001', # 换个组名防止读旧消息
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print(f"✅ Worker 已启动！(RAG 模式)")
    except Exception as e:
        print(f"❌ Kafka 连接失败: {e}")
        return

    for msg in consumer:
        data = msg.value
        task_id = data.get('task_id')
        user_prompt = data.get('prompt') # 用户的问题
        
        print(f"\n📨 [任务] {task_id} | 问题: {user_prompt}")
        
        # --- RAG 核心步骤 1: 检索 (Retrieve) ---
        print("🔍 正在检索知识库...")
        results = collection.query(
            query_texts=[user_prompt],
            n_results=1 # 只找最相关的那一条
        )
        
        # 获取检索到的知识 (如果有的话)
        retrieved_text = ""
        if results['documents'] and results['documents'][0]:
            retrieved_text = results['documents'][0][0]
            print(f"📖 检索到相关知识: {retrieved_text}")
        else:
            print("🤷‍♂️ 未检索到相关知识")

        # --- RAG 核心步骤 2: 增强 (Augment) ---
        # 构造一个新的 Prompt 给大模型
        if retrieved_text:
            final_prompt = f"""
            你是一个基于知识库的智能助手。请根据以下参考资料回答用户问题。
            
            【参考资料】：
            {retrieved_text}
            
            【用户问题】：
            {user_prompt}
            """
        else:
            final_prompt = user_prompt # 没查到就直接问

        # --- RAG 核心步骤 3: 生成 (Generate) ---
        try:
            payload = { "model": MODEL_NAME, "prompt": final_prompt, "stream": False }
            response = requests.post(OLLAMA_API_URL, json=payload)
            ai_answer = response.json().get("response", "")
        except Exception as e:
            ai_answer = f"推理报错: {str(e)}"

        print(f"💡 回答: {ai_answer[:50]}...")
        
        # 存入 Redis
        redis_client.set(f"result:{task_id}", ai_answer)

if __name__ == "__main__":
    start_worker()