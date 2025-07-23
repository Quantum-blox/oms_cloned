
import logging
import threading
from queue import Queue

class DatabaseProcessor:
    def __init__(self):
        self.db_queue = Queue()
        self.running = False
        self.task = threading.Thread(name="database-processor", target=self.__run, daemon=True)

    def __run(self):        
        logging.info(f'Task : {self.task.name} started!')
        while self.running:
            try:
                message = self.db_queue.get()
                if message is None:
                    break                    
                [order, func] = message
                logging.warning('DB order being processed : %s', str(order.order_id))
                if func:
                    func(order)
            except Exception as err:
                logging.error(
                    f'DB-Processor loop exception - {err=}, {type(err)=}')
                continue
        logging.info(f'Task : {self.task.name} exited!')
        

    def start(self):
        self.running = True       
        self.task.start()

    def stop(self):
        self.running = False
        self.db_queue.put(None)

    def put_message(self, message):
        # Need to consider any locking mechanism should be used in case of racing condition
        self.db_queue.put(message)
        
