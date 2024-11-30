import datetime
from settings import *
from random import random
from qb_utilities.pubsub.publisher import Publisher
import asyncio

class KafkaSimulator:
    def __init__(self):
        super().__init__()
        self.alive = False        
        self.publisher = Publisher().get_producer()
        
    async def run(self):
        self.alive = True
        while self.alive:
            indices = {'tradable': False, 'mode': 'full', 'instrument_token': 256265, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)}
            print(indices)
            self.publisher.send('ticks_index_spot_future_Socket', indices)
            await asyncio.sleep(2)
            
    def stop(self):
        self.alive = False 
        

kafka_index_publisher = KafkaSimulator()
asyncio.run(kafka_index_publisher.run())