import datetime
import json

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
            option_chain = [{'tradable': True, 'mode': 'full', 'instrument_token': 12139522, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)},
                            {'tradable': True, 'mode': 'full', 'instrument_token': 12139266, 'last_price': round(random()*10, 3), 'last_traded_quantity': 500, 'average_traded_price': round(random()*10, 3), 'volume_traded': 522200, 'total_buy_quantity': 197950, 'total_sell_quantity': 58800, 'ohlc': {'open': 0.9, 'high': 1.4, 'low': 0.4, 'close': 0.75}},
                            {'tradable': True, 'mode': 'full', 'instrument_token': 12139010, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)},
                            {'tradable': True, 'mode': 'full', 'instrument_token': 12139778, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)},
                            {'tradable': True, 'mode': 'full', 'instrument_token': 10000001, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)}]
            print(indices)
            self.publisher.send('ticks_index_spot_future_Socket', indices)
            self.publisher.send('ticks_nifty_optionChain_Socket', option_chain)
            await asyncio.sleep(2)

            
    def stop(self):
        self.alive = False 
        

def main():
    kafka_index_publisher = KafkaSimulator()
    asyncio.run(kafka_index_publisher.run())
    
if __name__ == '__main__':
    main()