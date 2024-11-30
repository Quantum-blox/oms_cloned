
import logging
import threading
from queue import Queue

class EventProcessor:
    def __init__(self):
        self.orders_queue = Queue()
        self.running = False
        self.task = threading.Thread(name="order-event-processor", target=self.__run, daemon=True)

    def __run(self):        
        logging.info(f'Task : {self.task.name} started!')
        while self.running:
            try:
                message = self.orders_queue.get()
                if message is None:
                    break                    
                [user, msg] = message
                logging.warning(
                    '{%s} user order being processed : %s', user.getName(), str(msg))
                user.getTradeManager().handle_order_events(msg)
            except Exception as err:
                logging.error(
                    f'EventProcessor loop exception - {err=}, {type(err)=}')
                continue
        logging.info(f'Task : {self.task.name} exited!')
        

    def start(self):
        self.running = True       
        self.task.start()

    def stop(self):
        self.running = False
        self.orders_queue.put(None)

    def put_message(self, message):
        # Need to consider any locking mechanism should be used in case of racing condition
        self.orders_queue.put(message)
        
        
        

from qb_utilities.pubsub.subscriber_oms_ticker import Ticker

class TickerProcessor:
    def start(self):
        Ticker.register_listener(self.handle_ticker_data)
        Ticker.subscribe(Ticker.topics)

    def stop(self):
        Ticker.unregister_listener(self.handle_ticker_data)
        Ticker.stop()

    def handle_ticker_data(self, data, *args):
        msg = data     
        print('TICK_DATA : ' + str(msg))  

