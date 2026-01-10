from kafka import KafkaProducer, KafkaConsumer
import json
import time
import threading

# 配置
TOPIC = 'test_debug_topic'
SERVER = 'localhost:9092'

def run_consumer():
    print("🔵 [消费者] 正在尝试连接 Kafka...")
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[SERVER],
            auto_offset_reset='earliest', # 从最早的消息开始读
            group_id='debug_group_001',
            consumer_timeout_ms=5000 # 5秒没消息就自动退出
        )
        print("🔵 [消费者] 连接成功，正在等待消息...")
        for msg in consumer:
            print(f"✅ [消费者] 成功收到消息: {msg.value.decode('utf-8')}")
        print("🔵 [消费者] 监听结束 (超时退出)")
    except Exception as e:
        print(f"❌ [消费者] 连接失败: {e}")

def run_producer():
    time.sleep(2) # 等消费者先启动
    print("🟠 [生产者] 正在尝试连接 Kafka...")
    try:
        producer = KafkaProducer(bootstrap_servers=[SERVER])
        msg = "Hello Kafka from Python!"
        producer.send(TOPIC, msg.encode('utf-8'))
        producer.flush()
        print(f"✅ [生产者] 消息已发送: {msg}")
    except Exception as e:
        print(f"❌ [生产者] 发送失败: {e}")

# 启动双线程测试
t1 = threading.Thread(target=run_consumer)
t2 = threading.Thread(target=run_producer)

t1.start()
t2.start()

t1.join()
t2.join()