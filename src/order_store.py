from qb_utilities.orders.order import Order
from qb_utilities.users.user import User
from settings import *

class OrderStore:
    def __init__(self, orders_handler_queue, ticker_handler_queue, callback):
                     
        super().__init__()
        self.orders_handler_queue = orders_handler_queue
        self.ticker_handler_queue = ticker_handler_queue
        self.live_orders = {}
        self.callback = callback
        self.orders_history = {}
        self.orders_instrument_token = {}
        
        self.build_orders_history()        
       
    def build_orders_history(self):
        # Fetch all user details from DB        
        self.users = User.get_user_list()
        
        self.strategies = []
        for user in self.users:
            self.strategies += user.strategies_id
        
        self.strategies = list(set(self.strategies))

        for strategy_id in self.strategies:
            self.live_orders.setdefault(strategy_id, Order.get_live_orders_by_strategy_id(strategy_id)) #Order.build_static_orders(strategy))
     
        for strategy in self.live_orders:
            for live_order in self.live_orders[strategy]:
                self.orders_instrument_token.setdefault(live_order.instrument_token, None)
                
        print(self.live_orders)        

    async def run_order_handler(self):
        while True:
            feed = await self.orders_handler_queue.get()
            if feed != None:
                data = feed
                print("ORDER DATA : " + str(data))              
                order = data
                if order.strategy_id != None:
                    if self.live_orders.__contains__(order.strategy_id):
                        self.live_orders[order.strategy_id].append(order)
                        if not self.orders_instrument_token.__contains__(order.instrument_token):
                            self.orders_instrument_token.setdefault(order.instrument_token, None)
                     
                    
    async def run_ticker_handler(self):
        while True:
            feed = await self.ticker_handler_queue.get()
            if feed != None:
                data = feed
                for instrument_token in self.orders_instrument_token:
                    for tick_item in data:
                        if tick_item["instrument_token"] == instrument_token:
                            self.orders_instrument_token[instrument_token] = tick_item
                            break
                        
    def get_best_bid(self, data, level):
        return data['depth']['buy'][level]['price'], data['depth']['buy'][level]['quantity']

    def get_best_ask(self, data, level):
        return data['depth']['sell'][level]['price'], data['depth']['sell'][level]['quantity']