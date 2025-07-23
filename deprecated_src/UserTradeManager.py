import logging
from multiprocessing import Process

from qb_utilities.instruments.instruments import Instruments
from qb_utilities.orders.order import Order
from qb_utilities.pubsub.subscriber import subscribe
from qb_utilities.trade.trade import Trade

from TradeManager import TradeManager

ENABLE_TESTING = True
# this defines, the percentage gap between trigger price and the limit price for options.
SL_L_RANGE_OPTIONS = 40
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_FUTURES = 5
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_OTHERS = 5
# wait time for an order to be in TradeState.OPEN
TRADE_STATE_OPEN_WAITTIME = 3


class UserTradeManager(Process):
    def __init__(self, user_id):
        super().__init__()
        self.tm_zerodha = None
        self.user_id = user_id
        # TODO: Sankar : Once we have option to choose strategies we need to enable this
        # self.strategies = UserSubscriptionModel.get_user_subscription(user_id)
        self.tick_listeners = []


        # # If trademanager is restarting, we have to get the states of previous order to maintain the state transitions.
        # self.fetch_recent_orders()
        # ScheduleJobs(on_market_close=self.handle_market_post_close)
        self.subscribe_ticks()
        self.tick_data = {}

    def __del__(self):
        print('closing trade manager')

    def start(self):
        """
        1. Need to get the list of brokers that customer has subscribed to
        2. Each broker should have an instance of TradeManager that will manage the broker related orders
        """
        self.tm_zerodha = TradeManager('zerodha', self.user_id, self.tick_data)
        self.tm_zerodha.start()
        pass

    def subscribe_ticks(self):
        logging.warn("Subscribing to tick_data")
        subscribe('tick_data', self.on_new_ticks)

    def on_new_ticks(self, topic, data, *args):
        for key, value in data.items():
            self.tick_data.setdefault(key, value)

        logging.warn(f'{self.tick_data} \n')

    def handle_market_post_close(self):
        Trade.move_live_trades_to_trade_history()
        Order.move_live_orders_to_order()