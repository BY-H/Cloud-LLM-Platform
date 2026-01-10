import redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

print("----- Redis 里的所有 Keys -----")
keys = r.keys('*')
print(keys)

if len(keys) > 0:
    print("\n----- 尝试读取第一个 Key 的值 -----")
    print(f"Key: {keys[0]}")
    print(f"Value: {r.get(keys[0])}")
else:
    print("\n❌ Redis 是空的！Worker 可能根本没写入成功。")