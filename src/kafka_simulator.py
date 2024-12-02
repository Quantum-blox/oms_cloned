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
            option_chain = [{'tradable': False, 'mode': 'full', 'instrument_token': 256265, 'last_price': round(random()*10, 3), 'ohlc': {'high': 24440.25, 'low': 24073.9, 'open': 24418.05, 'close': 24399.4}, 'change': round(random()*10, 3), 'exchange_timestamp': datetime.datetime(2024, 10, 25, 19, 19, 46)},
                            {'tradable': True, 'mode': 'full', 'instrument_token': 12315650, 'last_price': round(random()*10, 3), 'last_traded_quantity': 500, 'average_traded_price': round(random()*10, 3), 'volume_traded': 522200, 'total_buy_quantity': 197950, 'total_sell_quantity': 58800, 'ohlc': {'open': 0.9, 'high': 1.4, 'low': 0.4, 'close': 0.75}, 'change': -33.333333333333336, 'last_trade_time': '2024-11-27 15:29:59', 'oi': 214025, 'oi_day_high': 214025, 'oi_day_low': 136875, 'exchange_timestamp': '2024-11-27 17:34:55', 'depth': {'buy': [{'quantity': 975, 'price': 0.5, 'orders': 2}, {'quantity': 775, 'price': 0.4, 'orders': 2}, {'quantity': 3600, 'price': 0.35, 'orders': 2}, {'quantity': 14400, 'price': 0.3, 'orders': 8}, {'quantity': 25200, 'price': 0.25, 'orders': 14}], 'sell': [{'quantity': 100, 'price': 0.6, 'orders': 1}, {'quantity': 1000, 'price': 0.75, 'orders': 1}, {'quantity': 1800, 'price': 0.8, 'orders': 1}, {'quantity': 3300, 'price': 1.2, 'orders': 3}, {'quantity': 1800, 'price': 1.3, 'orders': 1}]}}]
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