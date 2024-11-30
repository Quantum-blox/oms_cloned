from enum import Enum
from datetime import datetime
import logging
import threading
import time
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.orders.order import Order

TRADE_STATE_OPEN_WAITTIME = 5

class OrderState(object):
    def __init__(self, user, order:Order, is_market_order):
        self.user = user
        self.order = order
        self.order_id = order.order_id
        self.order_status = order.order_status
        self.placed_time_stamp = datetime.now()
        self.modified_time_stamp = datetime.now()
        self.is_market_order = is_market_order
        
    def update(self, updated_order:Order, is_market_order):
        if self.order_status != updated_order.order_status:
            self.order = updated_order
            self.is_market_order = is_market_order
            self.order_status = updated_order.order_status
            self.modified_time_stamp = datetime.now()
            self.user.getTradeManager().order_status_changed(self.order_id, updated_order.order_status)
    
    def waittime_passed(self):
        delta = (datetime.now() - self.modified_time_stamp).total_seconds()
        if delta > TRADE_STATE_OPEN_WAITTIME:
            self.modified_time_stamp = datetime.now() ## This line should be removed if the order_waittime_passed should be triggerd every sec. Now it will be triggered every 5 secs
            self.user.getTradeManager().order_waittime_passed(self.order_id, self.is_market_order)         



class OrderStateMonitor:
    def __init__(self):
        self.order_completion_dict = {}
        self.running = False
        self.task = threading.Thread(name="order-monitor-processor", target=self.__run, daemon=True)

    def __run(self):
        while self.running:
            try:
                for order_state in self.order_completion_dict.values():
                    order_state.waittime_passed()
                time.sleep(1) # Do check every seconds
            except Exception as err:
                logging.error(
                    f'OrderMonitorProcessor loop exception - {err=}, {type(err)=}')
                continue

    def start(self):
        self.running = True
        self.task.start()

    def stop(self):
        self.running = False        
        
    def join_order_completion_pool(self, user, order:Order, is_market_order=False):
        if self.order_completion_dict.__contains__(order.order_id):
            self.order_completion_dict[order.order_id].update(order, is_market_order)            
        else:
            self.order_completion_dict[order.order_id] = OrderState(user, order, is_market_order)
            
            