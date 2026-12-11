"""One local execution queue; timer callers only submit work."""
from concurrent.futures import Future
from queue import Queue
from threading import Thread
import time


class Dispatcher:
    def __init__(self,initializer=None):
        self.queue=Queue();self.events=[];self.closed=False
        self.initializer=initializer
        self.thread=Thread(target=self._run,name='m06-canonical-dispatcher')
        self.thread.start()

    def _run(self):
        while True:
            item=self.queue.get()
            if item is None:return
            fn,args,future,submitted=item
            event={'function':fn.__name__,'submitted':submitted,'started':time.time()}
            try:
                if self.initializer:self.initializer()
                future.set_result(fn(*args));event['result']='COMPLETE'
            except BaseException as exc:future.set_exception(exc);event['result']=type(exc).__name__
            finally:event['finished']=time.time();self.events.append(event)

    def submit(self,fn,*args):
        if self.closed:raise RuntimeError('Dispatcher closed')
        future=Future();self.queue.put((fn,args,future,time.time()));return future

    def call(self,fn,*args):return self.submit(fn,*args).result()

    def close(self):
        self.closed=True;self.queue.put(None);self.thread.join()
