from qb_utilities.pubsub.subscriber import subscribe
from asyncio import Queue
         
class MQReceiver:
    def __init__(self, topic, running_loop):
        super().__init__()
        self.message_queue = Queue(maxsize=3)
        self.running_loop = running_loop
        self.topic = topic
      
    def get_queue(self):
        return self.message_queue
            
    def start(self):
        subscribe(self.topic, self.message_callback)
        
    def message_callback(self, topic, data, *args):
        if self.running_loop.is_running():
            # Hari-review: Why does it need to be a create task for tick queue?
            self.running_loop.create_task(self.message_queue.put(data))     
        
