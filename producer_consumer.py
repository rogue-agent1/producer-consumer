#!/usr/bin/env python3
"""producer_consumer - Classic synchronization problem."""
import sys, threading, time, random, queue
def simulate(buffer_size=5, n_producers=2, n_consumers=2, items=10):
    buf=queue.Queue(maxsize=buffer_size); produced=[0]; consumed=[0]; lock=threading.Lock()
    def producer(pid):
        for i in range(items):
            item=f"P{pid}-{i}"; buf.put(item, timeout=5)
            with lock: produced[0]+=1; print(f"  Producer {pid} put: {item} (buf: {buf.qsize()}/{buffer_size})")
            time.sleep(random.uniform(0.01,0.05))
    def consumer(cid):
        while True:
            try:
                item=buf.get(timeout=1)
                with lock: consumed[0]+=1; print(f"  Consumer {cid} got: {item} (buf: {buf.qsize()}/{buffer_size})")
                time.sleep(random.uniform(0.01,0.05)); buf.task_done()
            except queue.Empty:
                if produced[0]>=n_producers*items: break
    threads=[]
    for i in range(n_producers): t=threading.Thread(target=producer,args=(i,)); threads.append(t); t.start()
    for i in range(n_consumers): t=threading.Thread(target=consumer,args=(i,)); threads.append(t); t.start()
    for t in threads: t.join(timeout=30)
    print(f"\nProduced: {produced[0]}, Consumed: {consumed[0]}")
if __name__=="__main__":
    simulate()
