import asyncio
import threading
from qb_utilities.trade.trade import Trade
from qb_utilities.orders.order import Order
from qb_utilities.constants.OrderCategory import OrderCategory
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.constants.OrderType import OrderType
from qb_utilities.users.user import User
from settings import *
import copy

from datetime import datetime
import logging

TRADE_STATE_OPEN_WAITTIME = 5
TERMINAL_STATES = {"COMPLETE", "CANCELLED", "REJECTED"}


class OrderState(object):
    def __init__(self, user_session, order: Order):
        self.user = user_session
        self.order = order
        self.order_timestamp = datetime.now()
        self.enable_check = False
        self.is_limit_order = False

    def update(self, updated_order: Order):
        if updated_order.order_status == OrderStatus.CREATED:
            logging.warning("Racing condition order update  - so ignore it !!!")
            return

        self.order = updated_order
        self.order_timestamp = datetime.now()        

    def enable_monitoring(self, is_limit_order=False):
        self.enable_check = True
        self.order_timestamp = datetime.now()
        self.is_limit_order = is_limit_order
    
    def waittime_passed_check(self, tokens):
        # logging.debug(f"waittime_passed_check -> Available tokens: {list(tokens.keys())}")
        # logging.debug(f"waittime_passed_check -> Order instrument_token: {self.order.instrument_token}")
        if tokens.__contains__(str(self.order.instrument_token)):
            # logging.warning(f"{self.order.instrument_token} instrument-token found!")    
            tick_data = tokens[str(self.order.instrument_token)]
            # logging.debug(f"waittime_passed_check -> tick_data: {tick_data}")
        else:
            token_key = str(self.order.instrument_token)
            tick_data = tokens.get(token_key)
            # logging.debug(f"waittime_passed_check -> tick_data: {tick_data}")
            token_str = ''
            if not tick_data:  # Handles None or empty dict
                for token,_ in tokens.items():
                    token_str += str(token) + ", "
                logging.warning(f"{self.order.instrument_token} instrument-token NOT found!")     
                logging.warning(f"Tokens present in OMS: {token_str}") 

                # Temporarily disabling monitoring until tick arrives
                self.enable_check = False
                return
                    
        if self.is_limit_order:
            self.user.getTradeManager().limit_order_handler(self.order, tick_data)
        else:
            logging.warning(f"LIMIT order {self.order.order_id} entered into waittime pass check - exited from monitoring") 
            delta = (datetime.now() - self.order_timestamp).total_seconds()
            if delta > TRADE_STATE_OPEN_WAITTIME:
                self.user.getTradeManager().order_waittime_passed(self.order, tick_data)
                self.order_timestamp = datetime.now()

        if self.order.order_status in TERMINAL_STATES:
            self.enable_check = False


class OrderStateMonitor:
    def __init__(
        self,
        orders_handler_queue,
        ticker_handler_queue,
        db_saver_queue,
        user_manager,
        running_loop,
        callback,
    ):
        super().__init__()
        self.orders_handler_queue = orders_handler_queue
        self.ticker_handler_queue = ticker_handler_queue
        self.db_saver_queue = db_saver_queue
        self.user_manager = user_manager
        self.live_orders_pool = {}
        self.live_trades_pool = {}
        self.callback = callback
        self.orders_instrument_token = {}
        self.running_loop = running_loop

        self.build_orders_history()

    def build_orders_history(self):
        ## There will be broker related issues in the future - NEED TO BE REFACTORED
        live_orders = Order.get_all_live_orders()
        if not live_orders:
            print('Live orders data is empty')
            return None

        logging.warning(f"Total live orders {len(live_orders)}")        
        for idx, live_order in enumerate(live_orders):
            logging.warning(f"Loading live_order {idx} :  {live_order.order_id}")
            live_order: Order = live_order
            self.live_orders_pool.setdefault(
                live_order.order_id,
                OrderState(
                    self.user_manager[live_order.user_id],
                    live_order),
            )

            live_trade = Trade.get_live_trade_object_from_orderid(live_order.order_id)
            if live_trade != None:
                self.live_trades_pool.setdefault(live_trade.trade_id, live_trade)
                
        for id, order_state in self.live_orders_pool.items():
            if (
                order_state.order.instrument_token != None
                and order_state.order.instrument_token != "None"
            ):
                self.orders_instrument_token.setdefault(
                    str(order_state.order.instrument_token), None
                )

        # logging.warning(f"live_orders_loaded" + str(self.live_orders_pool))

    def build_current_previous_orders(self, user_session, data):
        try:
            current_order_id = data["order_id"]

            if self.live_orders_pool.__contains__(current_order_id):
                logging.info(
                    f"build_current_previous_orders order {current_order_id} Found ****** !"
                )
                prev_order: Order = self.live_orders_pool[current_order_id].order
                curent_order = Order()
                curent_order.load_from_dict(data, prev_order)
                self.live_orders_pool[current_order_id].update(curent_order)
                return curent_order, prev_order
            else:  # SHOULD BE CHECKED
                logging.error(
                    f"build_current_previous_orders order {current_order_id} NOT found!"
                )
                # RACING CONDITION IMPLEMTNATION GOES HERE - PLEASE CHANGE THE CODE IN ZERODHA PLACE ORDER => ADD Order before receiving OrderId
                # SELECT BASED ON USER_ID & TRADE_ID

                for tid, trade in self.live_trades_pool.items():
                    catgery_id = data["tag"][0] if data["tag"] != None else ""
                    trade_id = data["tag"][-12:] if data["tag"] != None else ""
                    limit_order_force_fill = data["tag"][1] if data["tag"] != None else ""
                    if tid[-12:] == trade_id:
                        curent_order = Order()
                        curent_order.load_from_dict(data)
                        curent_order.strategy_id = trade.strategy_id
                        curent_order.trade_id = tid
                        if catgery_id == "e":
                            curent_order.category = OrderCategory.ENTRY_ORDER
                        elif catgery_id == "s":
                            curent_order.category = OrderCategory.SL_ORDER
                        elif catgery_id == "t":
                            curent_order.category = OrderCategory.TARGET_ORDER

                        self.live_orders_pool.setdefault(
                            curent_order.order_id,
                            OrderState(user_session, curent_order),
                        )  # ADD
                        if limit_order_force_fill== 'F' and catgery_id == 'e' and curent_order.order_type == OrderType.LIMIT:
                            self.move_limit_order_waittime_check(curent_order)  # Enable monitoring for new order
                            
                        instrument_token = str(curent_order.instrument_token)
                        if not self.orders_instrument_token.__contains__(instrument_token):
                            self.orders_instrument_token.setdefault(
                                instrument_token, None
                            )

                return curent_order, None
        except Exception as e:
            logging.error(f"build_current_previous_orders exception!")

        return None, None

    def is_order_exist(self, order: Order):
        return self.live_orders_pool.__contains__(order.order_id)

    def get_order(self, trade_id, user_id, category: OrderCategory):
        logging.info(f"get_order -> trade_id {trade_id} user_id {user_id} category {category}")
        
        for id, order_state in self.live_orders_pool.items():
            live_order: Order = order_state.order
            logging.debug(f"[get_order] Checking order id={id} -> trade_id={live_order.trade_id}, user_id={live_order.user_id}, category={live_order.category}")
            print("Order Category", live_order.category)
            if (
                live_order.trade_id == trade_id
                and live_order.user_id == user_id
            ):
                if live_order.category == category:
                    logging.debug(f"Found matching category : {live_order.category}")
                    return copy.deepcopy(live_order)
                else:
                    logging.debug(f"Not Found matching category : {live_order.category}")



        # Only print when SL_ORDER was requested but not found
        # if category == OrderCategory.SL_ORDER:
        #     logging.warning(f"[get_order] No SL_ORDER found for trade_id={trade_id}, user_id={user_id}")
        return None
                                                                                                                    

    # def get_order(self, trade_id, user_id, category: OrderCategory):
    #     logging.info(f"get_order -> trade_id {trade_id} user_id {user_id} category {category}")
    #     for id, order_state in self.live_orders_pool.items():
    #         live_order: Order = order_state.order
    #         # logging.info(
    #         #     f"trade_id {live_order.trade_id} user_id {live_order.user_id} category {live_order.category}"
    #         # )
    #         logging.debug(f"[get_order] Checking order id={id} -> trade_id={live_order.trade_id}, user_id={live_order.user_id}, category={live_order.category}")
    #         if (
    #             live_order.trade_id == trade_id
    #             and live_order.user_id == user_id
    #             and live_order.category == category
    #         ):
    #             if live_order.category == OrderCategory.SL_ORDER:
    #                 logging.debug(f"[get_order] Found matching order: {live_order}")
    #             return copy.deepcopy(live_order)
    #     if live_order.category == OrderCategory.SL_ORDER:
    #         print("In Get Order Returning none for SL order")
    #     return None
    
    def get_order_by_id(self, order_id):
        if self.live_orders_pool.__contains__(order_id):
            return self.live_orders_pool[order_id].order
        return None

    def add_trade(self, new_trade: Trade):
        self.live_trades_pool.setdefault(new_trade.trade_id, new_trade)

    def update_trade(self, update_trade: Trade):
        if self.live_trades_pool.__contains__(update_trade.trade_id):
            self.live_trades_pool[update_trade.trade_id] = update_trade

    def get_trade(self, order: Order):
        if self.live_trades_pool.__contains__(order.trade_id):
            return self.live_trades_pool[order.trade_id]
        return None

    def put(self, user_session, order):
        if self.running_loop.is_running():
            self.running_loop.create_task(
                self.orders_handler_queue.put((user_session, order))
            )
    
    def trigger_completion(self, order):
        self.update_to_market(order)
        
    def enable_limit_order_monitoring(self, order):
        if self.live_orders_pool.__contains__(order.order_id):            
            self.live_orders_pool[order.order_id].update(order)
            self.live_orders_pool[order.order_id].enable_monitoring(is_limit_order=True)
            
    def move_limit_order_waittime_check(self, order):
        if self.live_orders_pool.__contains__(order.order_id):
            self.live_orders_pool[order.order_id].enable_monitoring(is_limit_order=False)# Should be set as False to exit from limit order monitoring to waittime pass check

    def update_to_limit(self, order):
        if self.live_orders_pool.__contains__(order.order_id):            
            order.order_type = OrderType.LIMIT
            self.live_orders_pool[order.order_id].update(order)
            self.live_orders_pool[order.order_id].enable_monitoring()

    def update_to_market(self, order):
        if self.live_orders_pool.__contains__(order.order_id):
            order.order_type = OrderType.MARKET
            self.live_orders_pool[order.order_id].update(order)
            self.live_orders_pool[order.order_id].enable_monitoring()

    def save(self, order):
        #self.saveAsync(params=[order])
        if self.running_loop.is_running():
            self.running_loop.create_task(self.db_saver_queue.put(order))

    def saveAsync(self, params):
        logging.info(f"Order save - thread starting!!!!!")
        threading.Thread(target=self.__save_db, args=params).start()

    def __save_db(self, order:Order):
        try:
            order.save()
            logging.info(f"Order save - thread executed!!!!!")
        except Exception as err:
            logging.error(f"Error saving order {order.order_id} in DB.")  

    async def run_order_handler(self):
        while True:
            feed = await self.orders_handler_queue.get()
            if feed != None:
                data = feed                
                (user_session, order) = data
                if self.live_orders_pool.__contains__(order.order_id):                    
                    self.live_orders_pool[order.order_id].update(order)  # UPDATE
                    instrument_token = str(order.instrument_token)
                    if (not self.orders_instrument_token.__contains__(instrument_token) and instrument_token != "None"):
                        self.orders_instrument_token.setdefault(instrument_token, None)
                else:
                    self.live_orders_pool.setdefault(order.order_id, OrderState(user_session, order))  # ADD
                    if order is not None and order.category==OrderCategory.ENTRY_ORDER and order.order_type == OrderType.LIMIT:
                        if order.tag[1]== 'F':
                            self.move_limit_order_waittime_check(order)  # Enable monitoring for new order
                    instrument_token = str(order.instrument_token)
                    if ((not self.orders_instrument_token.__contains__(instrument_token)) and instrument_token != "None"):
                        self.orders_instrument_token.setdefault(instrument_token, None)
                
    async def run_ticker_handler(self):
        while True:
            feed = await self.ticker_handler_queue.get()
            if feed is not None:
                data = feed
                for instrument_token in self.orders_instrument_token:                    
                    if instrument_token in data:
                        self.orders_instrument_token[instrument_token] = data[instrument_token]
                    else:
                        print("run_ticker_handler: Token not found", instrument_token)
                
    # async def run_ticker_handler(self):
    #     while True:
    #         feed = await self.ticker_handler_queue.get()
    #         if feed != None:
    #             # logging.debug(f'run_ticker_handler -> Received feed: {feed}')
    #             data = feed
    #             for instrument_token in self.orders_instrument_token:
    #                 # logging.debug(f'run_ticker_handler -> Checking token: {instrument_token}')
    #                 for tick_item in data:
    #                     # logging.debug(f'run_ticker_handler -> Tick item: {tick_item}')
    #                     if str(tick_item["instrument_token"]) == instrument_token:
    #                         logging.info(f'run_ticker_handler -> Inserting tick data Key {instrument_token}')
    #                         self.orders_instrument_token[instrument_token] = tick_item
    #                         break

    async def run_state_monitor(self):
        while True:
            await asyncio.sleep(1)
            try:
                for id, order_state in self.live_orders_pool.items():
                    if order_state.enable_check:
                        order_state.waittime_passed_check(self.orders_instrument_token)
            except Exception as err:
                logging.error(
                    f"OrderMonitorProcessor loop exception - {err=}, {type(err)=}"
                )
                continue

    async def run_db_saver(self):
        while True:
            order: Order = await self.db_saver_queue.get()
            if order != None:
                try:
                    order.save()
                except Exception as err:
                    logging.error(f"Error saving order {order.order_id} in DB.")
                    continue

    async def run(self):
        await asyncio.gather(
            self.run_ticker_handler(),
            self.run_order_handler(),
            self.run_state_monitor(),
            self.run_db_saver()
        )
