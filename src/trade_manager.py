from queue import Queue
from random import random
import logging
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
from qb_utilities.pubsub.subscriber_oms_strategy import Subscriber
from qb_utilities.trade.trade import Trade
from qb_utilities.utils.utils import Utils
from state_machine import OrderState, OrderStatus

from order_management.BaseOrderManager import OrderResponse, OrderExecutionState

# this defines, the percentage gap between trigger price and the limit price for options.
SL_L_RANGE_OPTIONS = 40
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_FUTURES = 5
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_OTHERS = 5
# wait time for an order to be in TradeState.OPEN
TRADE_STATE_OPEN_WAITTIME = 3

POLL_INTERVAL = 0.5

# Should be moved to Utilities
class Message:
    BROKER_ORDER_UPDATE  = 'broker_order_update'


class OrderStateUpdateMessage:
    def __init__(self, data):
        self.msg_type = Message.BROKER_ORDER_UPDATE
        self.data = data

def noop_event_feeder(message):
    pass

class TradeManager:

    def __init__(self, user_session, event_processor, order_manager, order_state_monitor):
        self.user = user_session
        self.event_processor = event_processor
        self.order_manager = order_manager
        self.order_state_monitor = order_state_monitor

        self.user_id = self.user.getId()
        self.user_name = self.user.getName()
        self.order_completion_dict = {}
        self.orders_history = {}
        self.event_feeder = noop_event_feeder

    def start(self):
        Subscriber.register_listener(self.handle_messages_from_strategy)
        Subscriber.subscribe(self.user.getStrategies())

    def stop(self):
        Subscriber.unregister_listener(self.handle_messages_from_strategy)
        Subscriber.stop()
        
    def set_event_feeder(self, event_feeder):
        self.event_feeder = event_feeder

###### STRATEGY SUBSCRIBER THREAD ######
    def handle_messages_from_strategy(self, data, *args):
        msg = data
        
        # filter the stategies other than user subscribed ones
        if not self.user.isSubscribed(msg.strategy_name):
            return

        logging.warning('{%s} user subcribed : %s',self.user_name, str(data.__dict__))
        order_message = [self.user, msg]
        self.event_processor.put_message(order_message)
        self.event_feeder({'account_id' : self.user_name, 'strategy_data' : data.__dict__})
        

###### WEB-HOOK RECEIVER THREAD ######
    def on_order_state_update(self, data):
        order_state_message = [self.user, OrderStateUpdateMessage(data)]
        self.event_processor.put_message(order_state_message)
        # logging.warning(data)

###### EVENT-PROCESSOR THREAD ######
    def handle_order_events(self, msg):
        logging.info(f'**** Msg Type **** {msg.msg_type}')
        if msg.msg_type == Msg.NEW_TRADE:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            logging.warning("New trade received for User : " +
                            str(self.user_id) + " " + str(trade.trade_id))
            self.__place_order(trade, True)

        elif msg.msg_type == Msg.UPDATE_STOPLOSS:
            logging.info('Update stop loss request received...' +
                            str(self.user_id) + " " + str(trade.trade_id))

            if trade is not None:
                trade_id = trade.trade_id
                sl_order = Order.get_live_sl_order_by_trade_id(
                    trade_id, self.user_id)  # DB BOTTLE-NECK - HINDERS THE THREAD PERFORMANCE
                sl_order.price = trade.stop_loss
                sl_order.order_type = trade.sl_order_type
                self.__modify_order(trade, sl_order)
            else:
                logging.error('Error retrieving trade details from db')

        elif msg.msg_type == Msg.UPDATE_ENTRY:
            logging.info('Update request received for entry order...' +
                            str(self.user_id) + " " + str(trade.trade_id))

            if trade != None:
                # ?????????????????????????????????????????????????????????????????????
                self.__modify_order(trade, OrderCategory.ENTRY_ORDER)
                entry_order = Order.get_live_entry_order_by_trade_id(
                    trade.trade_id, self.user_id)
                # ?????????????????????????????????????????????????????????????????????
                self.__modify_order(trade, entry_order)
            else:
                logging.error('Error retrieving trade details from db')

        elif msg.msg_type == Message.BROKER_ORDER_UPDATE:
            logging.info(
                f'Received new update for the order user {self.user_id}')
            # logging.warning(msg.data)
            self.__process_order_update(msg.data)

    def __process_order_update(self, data):
        self.order_manager.process_order_update(
            data, self.orders_history, self.user_id, self.__order_update_response_handler)  # ASYNC

    def __order_update_response_handler(self, response: OrderResponse):
        if response.success:
            order = response.order
            print('Update Order Response Received for order_id: ' + str(order.order_id))
            if response.result == OrderExecutionState.COMPLETED_ORDER:
                logging.info( f'Order execution is complete for the order = {order.order_id}')
            elif response.result == OrderExecutionState.PARTIALLY_FILLED:
                logging.info( f'Order is being partially filled for the order = {order.order_id}')
            elif response.result == OrderExecutionState.UPDATE_OFFLINE_ORDER:
                logging.info(f'Monitoring the order, {order.order_id} for filling it at best bid/ask')
                self.order_state_monitor.join_order_completion_pool(self.user, order, is_market_order=False)
            elif response.result == OrderExecutionState.UPDATE_ONLINE_ORDER:
                logging.info(f'The order is still open')                
                self.order_state_monitor.join_order_completion_pool(self.user, order, is_market_order=True)
            else:
                logging.info(f'Update Order - WORKING OK!!!')
        else:
            # Add some reference user id #BALA
            logging.error(f'Order execution failed')

    def __place_order(self, trade: Trade, is_entry_order):
        logging.warning('place_order %s' + trade.tradingsymbol)

        oip = OrderInputParams(trade.tradingsymbol)
        oip.trade_id = trade.trade_id
        oip.user = self.user
        oip.strategy_id = trade.strategy_id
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
            oip.price = trade.entry
        elif oip.order_type == OrderType.SL_LIMIT:
            oip.trigger_price = trade.entry
            oip.price = self.__get_limit_price(
                oip.trigger_price, oip.direction, oip.isFnO)

        logging.warning(oip)
        self.order_manager.placeOrder(
            oip, self.__place_order_response_handler)  # ASYNC

    def __place_order_response_handler(self, response: OrderResponse):
        if response.success:
            order: Order = response.order
            print('Place order Response Received for order_id: ' +
                  str(order.order_id))
            
            self.event_feeder({'ORDER' : order.serialize()})
            
            # DB_OPERATION SHOULD BE MOVED TO SEPARATE THREAD
            order.save()

            logging.info(
                'TradeManager: Execute trade successful for trade %s', order.trade_id)
        else:
            # TODO Sankar: Telegram message, with high priority - RETRY IMPLEMENTATION
            self.event_feeder({'ORDER_ERROR' : response.message})
            logging.error('Order placing error - KiteException!!!')

    def __modify_order(self, trade: Trade, order: Order):
        logging.info(
            f'Modifying order_id : {order.order_id} | order_category : {order.category}')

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
            _omp.newPrice = self.__get_limit_price(
                _omp.newTriggerPrice, Direction.SHORT, is_fno)
        elif order.order_type == OrderType.MARKET:
            _omp.newPrice = float(0.0)

        _omp.newQty = int(order.quantity)

        ############## BALA - MOVED TO ORDER MANAGER - ASYNC ##############
        # order.last_order_update_timestamp = Utils.getEpoch()
        # order.save()
        ############## BALA - MOVED TO ORDER MANAGER - ASYNC##############

        logging.warning(f'Modifying order.. : {order.order_id}')
        self.order_manager.modifyOrder(
            order, _omp, self.__modify_order_response_handler)  # ASYNC

    def __modify_order_response_handler(self, response: OrderResponse):
        if response.success:
            order: Order = response.order
            logging.info(f"Modify order successful : {order.order_id}")
            self.event_feeder({'ORDER' : order.serialize()})
        else:
            logging.error(f"Error in modifying an order : {order.order_id}")
            self.event_feeder({'ORDER_ERROR' : response.message})            

    def __get_limit_price(self, trigger_price, direction, is_fno=True):

        if is_fno == True:
            limit_pct = SL_L_RANGE_OPTIONS
        # elif oip.is_futures == True:
        #    limit_pct = SL_L_RANGE_FUTURES
        else:
            limit_pct = SL_L_RANGE_OTHERS

        limit_range = (trigger_price * (limit_pct / 100))
        limit_price = (trigger_price + limit_range) if direction is Direction.LONG else (
            trigger_price - limit_range)
        logging.warning("limit_price " + str(limit_price))
        return self.__get_rounddown_value_of_tick(limit_price, 0.05)

    def __get_rounddown_value_of_tick(self, price, tick_size):
        if price % tick_size == 0:
            return price
        else:
            return (price // tick_size) * tick_size

    def __get_roundup_value_of_tick(self, price, tick_size):
        if price % tick_size == 0:
            return price
        else:
            return (price // tick_size) + 1 * tick_size

    def __get_best_bid(self, data, level):
        return data['buy_depth'][level]['price'], data['buy_depth'][level]['quantity']

    def __get_best_ask(self, data, level):
        return data['sell_depth'][level]['price'], data['buy_depth'][level]['quantity']
###### EVENT-PROCESSOR THREAD ######

###### ORDER-MONITOR-PROCESSOR THREAD ######
    def order_waittime_passed(self, order_id, is_market_order):
        print ('Order waittime Passed : ' + str(order_id))
        osp = self.orders_history[order_id]        
        if not osp.status in self.get_order_manager().TERMINAL_STATES:
            if self.tick_data[osp.trading_symbol] is not None and not is_market_order:
                if osp.transaction_type == 'BUY':
                    best_price, qty = self.get_best_bid(self.tick_data[osp.trading_symbol], level=0)
                elif osp.transaction_type == 'SELL':
                    best_price, qty = self.get_best_ask(self.tick_data[osp.trading_symbol], level=0)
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

    def order_status_changed(self, order_id, event:OrderStatus):
        print (f'Order Status Changed {order_id}: {event}') 
        
###### ORDER-MONITOR-PROCESSOR THREAD ###### 


