# 文件: store_plugin/config.py
import os
REDIS_URL = "redis://:root@localhost:6373/3"
POSTGRES_URL = "postgresql+asyncpg://store_plugin:store_plugin@localhost:5432/store_plugin"
BASE_URL = "https://api.siliconflow.cn/v1"
API_KEY = os.getenv("API_KEY", None)

if __name__ == "__main__":
    from redis import Redis
    client = Redis.from_url(REDIS_URL, decode_responses=True)
    print(client.ping())
