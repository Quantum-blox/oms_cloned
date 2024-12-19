import asyncio
from qb_utilities.orders.order import Order
from qb_utilities.users.user import User
from settings import *

from datetime import datetime
import logging

TRADE_STATE_OPEN_WAITTIME = 10 #5

class OrderState(object):
    def __init__(self, user_session, order:Order, is_market_order):
        self.user = user_session
        self.order = order
        self.is_market_order = is_market_order
        self.order_timestamp = datetime.now()
        self.enable_check = False
        
    def update(self, updated_order:Order, is_market_order):
        self.order = updated_order
        self.is_market_order = is_market_order
        self.order_timestamp = datetime.now()
        
    def enable_waittime_check(self):
        self.enable_check = True
        self.order_timestamp = datetime.now()
   
    def waittime_passed_check(self, tick_data):
        delta = (datetime.now() - self.order_timestamp).total_seconds()
        if delta > TRADE_STATE_OPEN_WAITTIME:
            self.user.getTradeManager().order_waittime_passed(self.order, tick_data[self.order.instrument_token], self.is_market_order)
            self.order_timestamp = datetime.now()     


class  OrderStateMonitor:
    def __init__(self, orders_handler_queue, ticker_handler_queue, user_manager, running_loop, callback):                     
        super().__init__()
        self.orders_handler_queue = orders_handler_queue
        self.ticker_handler_queue = ticker_handler_queue
        self.user_manager = user_manager
        self.live_orders_pool = {}
        self.callback = callback
        self.orders_history = {}
        self.orders_instrument_token = {}
        self.running_loop = running_loop
        
        self.build_orders_history()        
       
    def build_orders_history(self):        
        ## There will be broker related issues in the future - NEED TO BE REFACTORED
        live_orders = Order.get_all_live_orders()
        
        for live_order in live_orders:
            live_order: Order = live_order
            self.live_orders_pool.setdefault(live_order.order_id, OrderState(self.user_manager[live_order.user_id], live_order, live_order.is_live))                
     
        for id, order_state in self.live_orders_pool.items():           
            self.orders_instrument_token.setdefault(str(order_state.order.instrument_token), None)
                
        logging.warning(f'live_orders_loaded' + str(self.live_orders_pool))
        
    def build_current_previous_orders(self, user_session, data, is_market_order):        
        try:
            curent_order = Order()
            curent_order.load_from_dict(data)
            
            if self.live_orders_pool.__contains__(curent_order.order_id):
                logging.error(f'build_current_previous_orders order {curent_order.order_id} Found ****** !')
                prev_order: Order = self.live_orders_pool[curent_order.order_id].order
                curent_order.user_id = prev_order.user_id
                curent_order.trade_id = prev_order.trade_id
                curent_order.strategy_id = prev_order.strategy_id
                return curent_order, prev_order            
            else: # SHOULD BE CHECKED
                logging.error(f'build_current_previous_orders order {curent_order.order_id} NOT found!')
                # RACING CONDITION IMPLEMTNATION GOES HERE - PLEASE CHANGE THE CODE IN ZERODHA PLACE ORDER => ADD Order before receiving OrderId
                # SELECT BASED ON USER_ID & TRADE_ID
                # prev_order: Order = self.get_order_tradeid_userid(self, '''TRADE_ID_REQUIRED''', user_session.getId())
            #     self.live_orders_pool.setdefault(curent_order.order_id, OrderState(user_session, curent_order, is_market_order))  #ADD
            #     if not self.orders_instrument_token.__contains__(curent_order.instrument_token):
            #         self.orders_instrument_token.setdefault(curent_order.instrument_token, None)
            #     return curent_order, curent_order
        except Exception as e:
            logging.error(f'build_current_previous_orders exception!')
                    
        return None, None
    
    def get_order_tradeid_userid(self, trade_id, user_id):
        for id, order_state in self.live_orders_pool.items():           
            live_order: Order = order_state.order
            if live_order.trade_id == trade_id and live_order.user_id == user_id:
                return live_order
        return None
    
    def put(self, user_session, order, is_market_order):
        if self.running_loop.is_running():
            self.running_loop.create_task(self.orders_handler_queue.put((user_session, order, is_market_order)))  
        
    def update_to_bidask(self, order):
        if self.live_orders_pool.__contains__(order.order_id):
            self.live_orders_pool[order.order_id].update(order, False)            
            self.live_orders_pool[order.order_id].enable_waittime_check()
            
    def update_to_market(self, order):
        if self.live_orders_pool.__contains__(order.order_id):
            self.live_orders_pool[order.order_id].update(order, True)            
            self.live_orders_pool[order.order_id].enable_waittime_check()
        
    async def run_order_handler(self):
        while True:
            feed = await self.orders_handler_queue.get()
            if feed != None:
                data = feed
                print("ORDER HANDELER QUEUE EXECUTED **** : " + str(data))              
                (user_session, order, is_market_order) = data
                if self.live_orders_pool.__contains__(order.order_id):
                    self.live_orders_pool[order.order_id].update(order, is_market_order) #UPDATE
                else:
                    self.live_orders_pool.setdefault(order.order_id, OrderState(user_session, order, is_market_order))  #ADD
                    if not self.orders_instrument_token.__contains__(order.instrument_token):
                        self.orders_instrument_token.setdefault(order.instrument_token, None) 
                            
                    
    async def run_ticker_handler(self):
        while True:
            feed = await self.ticker_handler_queue.get()
            if feed != None:
                data = feed
                for instrument_token in self.orders_instrument_token:
                    for tick_item in data:
                        if str(tick_item["instrument_token"]) == instrument_token:
                            self.orders_instrument_token[instrument_token] = tick_item
                            break
                        
                        
    async def run_state_monitor(self):
        while True:
            await asyncio.sleep(1)
            try:                
                for id, order_state in self.live_orders_pool.items():
                    if order_state.enable_check:
                        order_state.waittime_passed_check(self.orders_instrument_token)                
            except Exception as err:
                logging.error(f'OrderMonitorProcessor loop exception - {err=}, {type(err)=}')
                continue
            
    async def run(self):
        await asyncio.gather(self.run_ticker_handler(), self.run_order_handler(), self.run_state_monitor())
  
