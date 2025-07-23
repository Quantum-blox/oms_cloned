import asyncio
import concurrent.futures
import json
import logging
import multiprocessing
from multiprocessing import Process
from random import random

from qb_utilities.constants.Direction import Direction
from qb_utilities.constants.Msg import Msg
from qb_utilities.constants.OrderCategory import OrderCategory
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.constants.OrderType import OrderType
from qb_utilities.constants.Segment import Segment
from qb_utilities.orders.order import Order
from qb_utilities.orders.order_history import OrderHistory
from qb_utilities.orders.order_input_params import OrderInputParams
from qb_utilities.orders.order_modify_params import OrderModifyParams
from qb_utilities.pubsub.subscriber import subscribe
from qb_utilities.qb_broker_login.zerodha.zerodha_login import QBZerodhaLogin
from qb_utilities.trade.trade import Trade
from qb_utilities.utils.utils import Utils

from order_management.sand_box.sandbox_live_order_monitor import SandBoxLiveOrderMonitor
from order_management.zerodha.zerodha_live_order_monitor import ZerodhaLiveOrderMonitor
from order_management.zerodha.ZerodhaOrderManager import ZerodhaOrderManager
from order_management.sand_box.sandbox_order_manager import SandBoxOrderManager

# this defines, the percentage gap between trigger price and the limit price for options.
SL_L_RANGE_OPTIONS = 40
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_FUTURES = 5
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_OTHERS = 5
# wait time for an order to be in TradeState.OPEN
TRADE_STATE_OPEN_WAITTIME = 3


class TradeManager(Process):

    def __init__(self, broker, user_id, tick_data):
        super().__init__()
        self.broker = broker
        self.tick_data = tick_data
        self.user_id = user_id
        self.trade_list = []
        self.event_q = multiprocessing.Queue()
        self.osps = {}

    def initiate(self):
        if self.broker == 'zerodha':
            self.broker_handle = QBZerodhaLogin.get_instance().get_broker_handle()
            self.broker_app_details = QBZerodhaLogin.get_instance().get_broker_app_details()
            '''
            1. Get list of strategies subscribed to the particular broker from db
            2. Subscribe to the strategy that this broker trade through kafka
            TODO -> FUTURE_UPGRADE:
            A user may use some strategy in a broker, and some on a different broker. So we have to get the list of
            strategies subscribed to a particular broker.
            '''
            strategies = ['SAMPLE-TSS', 'NIFTY-TSS', 'BANKNIFTY-TSS']
            self.subscribe_to_strategies(strategies)
            ZerodhaLiveOrderMonitor.get_instance().init_kite_connection(self.broker_app_details,
                                                                        self.on_order_state_update)
        elif self.broker == 'sandbox':
            self.broker_handle = QBZerodhaLogin.get_instance().get_broker_handle()
            self.broker_app_details = QBZerodhaLogin.get_instance().get_broker_app_details()
          
            SandBoxLiveOrderMonitor.get_instance().init_sandbox_connection(self.on_order_state_update)

    def on_order_state_update(self, data):
        logging.warn(data)
        # OrderHistory.push_order_history_to_db(data)
        event = {
            "msg": Msg.BROKER_ORDER_UPDATE,
            "data": data
        }
        self.event_q.put(event)

    async def poll_for_order_completion(self, data, order_id, is_market_order=False):
        await asyncio.sleep(ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME)
        osp = self.osps[order_id]
        with concurrent.futures.ThreadPoolExecutor() as pool:
            result = await loop.run_in_executor(
                pool, lambda: self.get_order_manager().get_last_order_state(order_id))
            if result:
                if result.get('status') in self.get_order_manager().TERMINAL_STATES:
                    self.get_order_manager().check_for_updates_in_order_status(result, True)
                    logging.info('Modifying the price to best bid/ask')
                    return 1
                    # TODO : what if tick data is not received?
                else:
                    if self.tick_data[osp.trading_symbol] is not None and not is_market_order:
                        if osp.transaction_type == 'BUY':
                            best_price, qty = self.get_best_bid(
                                self.tick_data[osp.trading_symbol], level=0)
                        elif osp.transaction_type == 'SELL':
                            best_price, qty = self.get_best_ask(
                                self.tick_data[osp.trading_symbol], level=0)
                        osp.order_type = OrderType.LIMIT
                    else:
                        logging.error(f'Error getting tick data for the symbol \
                                                                        {osp.trading_symbol} : {len(self.tick_data)}')
                        # TODO: Hari to look into this. Make it market order?
                        best_price = 0.0
                        osp.order_type = OrderType.MARKET

                    osp.price = best_price
                    logging.warn('New order parameters ' + str(osp.__dict__))
                    # self.get_order_manager().modify_trade(trade, osp)

    async def event_executor(self, event):
        logging.warn(event)
        msg = event["msg"]
        data = event["data"]

        if msg == Msg.NEW_TRADE:
            logging.warn(f'Received new trade for the user {self.user_id}')
            #BALA - TESTNG
            logging.warn('NEW TRADE ORDER HANDLED - BALA')
            return
            #BALA - TESTNG
            try:
                with concurrent.futures.ThreadPoolExecutor() as pool:
                    result = await loop.run_in_executor(
                        pool, lambda: self.place_order(data, True))
            except Exception as e:
                logging.error(f"{e}")

        elif msg == Msg.BROKER_ORDER_UPDATE:
            logging.info(f'Received new update for the order user {self.user_id}')
            logging.warn(data)
            
            #BALA - TESTNG
            logging.warn('ORDER UPDATE HANDLED - BALA')
            return
            #BALA - TESTNG
            with concurrent.futures.ThreadPoolExecutor() as pool:
                result, order_id = await loop.run_in_executor(
                    pool, lambda: self.get_order_manager().process_order_update(data, self.osps, self.user_id))
                '''
                Possible results after processing order update. Note: this logic can differ from broker to broker
                Zerodha:
                1: The order has reached one of the terminal states. Refer ZerodhaOrderManager.TERMINAL_STATES
                    a. If the order is an entry order and it has an stop loss order, we have to place it here  
                2: The orders are partially getting filled
                3: The market has reached trigger price -> 
                    a. Monitor if the order is getting filled, periodically for 
                    ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME
                    b. If time exceeds the ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME, modify it to best bid/ask
                4: The market has reached trigger price - modified to best bid/ask but it is still open.
                    a. Monitor if the order is getting filled, periodically for 
                    ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME
                    b. If time exceeds the ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME, modify it to MarketOrder
                '''

                if result == 1:
                    logging.info(f'Order execution is complete for the order = {order_id}')
                elif result == 2:
                    logging.info(f'Order is being partially filled for the order = {order_id}')
                elif result == 3:
                    logging.info(f'Monitoring the order, {order_id} for filling it at best bid/ask')
                    # Here we wait for ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME, but ideally the time at which
                    # the order was updated in the exchange could be in the past. We wait from the time we receive an
                    # update. Can this be an efficient approach?
                    await asyncio.sleep(ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME)
                    r = await self.poll_for_order_completion(data, order_id)
                elif result == 4:

                    r = await self.poll_for_order_completion(data, order_id, is_market_order=True)
                    logging.info(f'The order is still open')

    async def event_distributor(self, event_q):
        logging.info(f'Starting the event distributor engine for the user {self.user_id}')
        asyncio.create_task(self.heartbeat())
        while True:
            event = await loop.run_in_executor(None, event_q.get)
            asyncio.create_task(self.event_executor(event))
            await asyncio.sleep(0.1)

    def run(self):
        self.initiate()
        global loop
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(self.event_distributor(self.event_q))

    def subscribe_to_strategies(self, strategies):
        for strategy in strategies:
            logging.info(f'{self.user_id} subscribing to strategy {strategy}')
            subscribe(strategy, self.handle_messages_from_strategy)

    def handle_messages_from_strategy(self, topic, data, *args):
        # json_data = json.loads(msg.value.decode('utf8').replace("'", '"'))

        # logging.warn(data)
        msg = json.loads(data)

        # logging.warn(msg)
        trade = Trade()
        trade.load_from_dict(msg['trade'])

        '''
        New orders from the strategy, will be scheduled directly for execution.
        '''
        if msg['msg_type'] == Msg.NEW_TRADE:
            logging.warn("New trade received for User : " +
                         str(self.user_id) + " " + str(trade.trade_id))
            # self.subscribe_ticks(msg['trade']['trading_token'])
            event = {
                "msg": Msg.NEW_TRADE,
                "data": trade
            }
            self.event_q.put(event)

        elif msg['msg_type'] == Msg.UPDATE_STOPLOSS:
            logging.info('Update stop loss request received...')
            # self.subscribe_ticks(msg['trade']['trading_token'])
            if trade is not None:
                trade_id = msg['trade']['trade_id']
                sl_order = Order.get_live_sl_order_by_trade_id(trade_id, self.user_id)
                sl_order.price = trade.stop_loss
                sl_order.order_type = trade.sl_order_type
                self.modify_trade(trade, sl_order)
            else:
                logging.error('Error retrieving trade details from db')

        elif msg['msg_type'] == Msg.UPDATE_ENTRY:

            logging.info('Update request received for entry order...')
            if trade != None:
                self.modify_trade(
                    trade, OrderCategory.ENTRY_ORDER)
                entry_order = Order.get_live_entry_order_by_trade_id(trade_id, self.user_id)
                self.modify_trade(
                    trade, entry_order)
            else:
                logging.error('Error retrieving trade details from db')

    def get_order_manager(self):
        if self.broker == 'zerodha':
            return ZerodhaOrderManager(self.broker_handle)
        else:
            return SandBoxOrderManager(self.broker_handle)

    async def heartbeat(self):
        while True:
            logging.info(f'Beating..{self.user_id}')
            await asyncio.sleep(60)

    def place_order(self, trade: Trade, is_entry_order):
        # TODO Hari: Catch all exception and do retry mechanism based on need
        logging.warn('place_order %s' + trade.tradingsymbol)

        oip = OrderInputParams(trade.tradingsymbol)
        oip.isFnO = trade.is_futures or trade.is_options
        if oip.isFnO:
            oip.exchange = 'NFO'
            oip.segment = Segment.FNO
        oip.product_type = trade.product_type
        oip.qty = trade.requested_qty

        if is_entry_order:
            logging.info('placeEntryOrder')
            oip.direction = trade.direction
            oip.order_type = trade.entry_order_type
            oip.is_entry_order = True
        else:
            logging.info('placeSLOrder')
            oip.direction = Direction.SHORT if trade.direction == Direction.LONG else Direction.LONG
            oip.order_type = trade.sl_order_type
            oip.is_entry_order = False

        if oip.order_type == OrderType.LIMIT:
            # TODO : Check if the entry is matching the intraday execution range
            # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
            oip.price = trade.requested_entry
        elif oip.order_type == OrderType.SL_LIMIT:
            oip.trigger_price = trade.requested_entry
            oip.price = self.get_limit_price(oip.trigger_price, oip.direction, oip.isFnO)

        try:
            logging.warn(oip)
            order: Order = self.get_order_manager().placeOrder(oip)
            order.order_status = OrderStatus.CREATED
            order.category = OrderCategory.ENTRY_ORDER if is_entry_order else OrderCategory.SL_ORDER

            # Updated the trade_id and user id for the order
            order.user_id = self.user_id
            order.trade_id = trade.trade_id
            order.save()

            logging.info(
                'TradeManager: Execute trade successful for trade %s', trade.__dict__)
        except Exception as e:
            # TODO Sankar: Telegram message, with high priority
            logging.error('KiteException!!!' + str(e) + " " + str(type(e)))
            raise Exception(e)
        return 1

    def modify_order(self, trade: Trade, order: Order):
        logging.info(f'Modifying order_id : {order.order_id} | order_category : {order.category}')

        _omp = OrderModifyParams()

        is_fno = True if (trade.is_futures ==
                          True or trade.is_options == True) else False

        _omp.newOrderType = order.order_type

        if order.order_type == OrderType.LIMIT:
            # TODO : Check if the entry is matching the intraday execution range
            # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
            _omp.newPrice = order.price
            pass
        elif order.order_type == OrderType.SL_LIMIT:
            _omp.newOrderType = OrderType.SL
            _omp.newTriggerPrice = order.price
            _omp.newPrice = self.get_limit_price(_omp.newTriggerPrice, Direction.SHORT, is_fno)
        elif order.order_type == OrderType.MARKET:
            _omp.newPrice = float(0.0)

        _omp.newQty = int(order.quantity)

        try:
            logging.warn('Modifying..')
            order.last_order_update_timestamp = Utils.getEpoch()
            order.save()
            self.get_order_manager().modifyOrder(order, _omp)

        except Exception as e:
            logging.error('Error in modifying the order!!!')
            logging.error(e)
            return None
        return trade

    def modify_order_success_ballback(self, trade):
        logging.warn('Modify order successful')

    def modify_order_error_callback(self, e):
        logging.error(f'Error in modifying an order {e}')

    def get_limit_price(self, trigger_price, direction, is_fno=True):

        if is_fno == True:
            limit_pct = SL_L_RANGE_OPTIONS
        # elif oip.is_futures == True:
        #    limit_pct = SL_L_RANGE_FUTURES
        else:
            limit_pct = SL_L_RANGE_OTHERS

        limit_range = (trigger_price * (limit_pct / 100))
        limit_price = (trigger_price + limit_range) if direction is Direction.LONG else (
                trigger_price - limit_range)
        logging.warn("limit_price " + str(limit_price))
        return self.get_rounddown_value_of_tick(limit_price, 0.05)

    def get_rounddown_value_of_tick(self, price, tick_size):
        if price % tick_size == 0:
            return price
        else:
            return (price // tick_size) * tick_size

    def get_roundup_value_of_tick(self, price, tick_size):
        if price % tick_size == 0:
            return price
        else:
            return (price // tick_size) + 1 * tick_size

    def get_best_bid(self, data, level):
        return data['buy_depth'][level]['price'], data['buy_depth'][level]['quantity']

    def get_best_ask(self, data, level):
        return data['sell_depth'][level]['price'], data['buy_depth'][level]['quantity']
