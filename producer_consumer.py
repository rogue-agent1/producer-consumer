#!/usr/bin/env python3
"""Producer-consumer — bounded buffer with semaphores."""
import threading, time, random, sys

class BoundedBuffer:
    def __init__(self, size):
        self.buffer = []; self.size = size
        self.mutex = threading.Lock()
        self.empty = threading.Semaphore(size)
        self.full = threading.Semaphore(0)
        self.stats = {"produced": 0, "consumed": 0}
    def produce(self, item):
        self.empty.acquire()
        with self.mutex:
            self.buffer.append(item)
            self.stats["produced"] += 1
        self.full.release()
    def consume(self):
        self.full.acquire()
        with self.mutex:
            item = self.buffer.pop(0)
            self.stats["consumed"] += 1
        self.empty.release()
        return item

if __name__ == "__main__":
    buf = BoundedBuffer(5)
    done = threading.Event()
    def producer(pid, n):
        for i in range(n):
            buf.produce(f"P{pid}-{i}")
            time.sleep(random.uniform(0.01, 0.05))
        if pid == 0: done.set()
    def consumer(cid):
        while not done.is_set() or buf.buffer:
            try:
                buf.full.acquire(timeout=0.2)
                with buf.mutex:
                    if buf.buffer: item = buf.buffer.pop(0); buf.stats["consumed"] += 1
                buf.empty.release()
            except: pass
    threads = []
    for i in range(3): threads.append(threading.Thread(target=producer, args=(i, 10)))
    for i in range(2): threads.append(threading.Thread(target=consumer, args=(i,)))
    for t in threads: t.start()
    for t in threads: t.join(timeout=5)
    print(f"Produced: {buf.stats['produced']}, Consumed: {buf.stats['consumed']}")
    print(f"Buffer remaining: {len(buf.buffer)}")
