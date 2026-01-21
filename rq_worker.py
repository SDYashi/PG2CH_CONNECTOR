import os
from redis import Redis
from rq import Worker, Queue, Connection

listen = [os.getenv("RQ_QUEUE", "pgch")]
redis_url = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")

if __name__ == "__main__":
    conn = Redis.from_url(redis_url)
    with Connection(conn):
        worker = Worker([Queue(n) for n in listen])
        worker.work(with_scheduler=False)
