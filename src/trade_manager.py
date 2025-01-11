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
from qb_utilities.logger import log
from order_state_monitor import OrderStateMonitor

from order_management.BaseOrderManager import OrderResponse, OrderExecutionState

# TODO-Hari : The trigger range, is different for different brokers. To read about different brokers and modify this.

# this defines, the percentage gap between trigger price and the limit price for options.
SL_L_RANGE_OPTIONS = 10
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_FUTURES = 5
# this defines, the percentage gap between trigger price and the limit price for futures.
SL_L_RANGE_OTHERS = 5
# wait time for an order to be in TradeState.OPEN
TRADE_STATE_OPEN_WAITTIME = 3

POLL_INTERVAL = 0.5


# Should be moved to Utilities
class Message:
    BROKER_ORDER_UPDATE = "broker_order_update"


class OrderStateUpdateMessage:
    def __init__(self, data):
        self.msg_type = Message.BROKER_ORDER_UPDATE
        self.data = data


def noop_event_feeder(message):
    pass


class TradeManager:

    def __init__(self, user_session, event_processor, order_manager):
        self.user = user_session
        self.event_processor = event_processor
        self.order_manager = order_manager

        self.user_id = self.user.getId()
        self.user_name = self.user.getName()
        self.order_completion_dict = {}
        self.orders_history = {}
        self.event_feeder = noop_event_feeder
        logger_name = f"trade_manager-{self.user_id}"
        log.init_logger(logger_name)

    def start(self):
        Subscriber.register_listener(self.handle_messages_from_strategy)
        Subscriber.subscribe(self.user.getStrategies())

    def stop(self):
        Subscriber.unregister_listener(self.handle_messages_from_strategy)
        Subscriber.stop()

    def set_event_feeder(self, event_feeder):
        self.event_feeder = event_feeder

    def set_order_state_monitor(self, order_state_monitor):
        self.order_state_monitor: OrderStateMonitor = order_state_monitor

    ###### STRATEGY SUBSCRIBER THREAD ######
    def handle_messages_from_strategy(self, data, *args):
        msg = data

        # filter the stategies other than user subscribed ones
        if not self.user.isSubscribed(msg.strategy_name):
            return

        logging.warning("{%s} user subcribed : %s", self.user_name, str(data.__dict__))
        order_message = [self.user, msg]
        self.event_processor.put_message(order_message)
        # self.event_feeder({'account_id' : self.user_name, 'strategy_data' : data.__dict__})

    ###### WEB-HOOK RECEIVER THREAD ######
    def on_order_state_update(self, data):
        order_state_message = [self.user, OrderStateUpdateMessage(data)]
        self.event_processor.put_message(order_state_message)
        # logging.warning(data)

    ###### EVENT-PROCESSOR THREAD ######
    def handle_order_events(self, msg):
        logging.info(f"**** Msg Type **** {msg.msg_type}")
        if msg.msg_type == Msg.NEW_TRADE:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.add_trade(trade)  # Inserting trade into live_store
            logging.warning(
                "New trade received for User : "
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )
            self.__place_order(trade, OrderCategory.ENTRY_ORDER)

        elif msg.msg_type == Msg.UPDATE_STOPLOSS:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.update_trade(
                trade
            )  # Updating trade into live_store
            logging.info(
                "Update stop loss request received..."
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )

            if trade != None:

                trade_id = trade.trade_id
                sl_order = self.order_state_monitor.get_order(
                    trade_id, self.user_id, OrderCategory.SL_ORDER
                )
                if sl_order != None:
                    # Hari-Review: We are updating the memory before the modification is successful.
                    sl_order.price = trade.stop_loss
                    sl_order.order_type = trade.sl_order_type
                    self.__modify_order(trade, sl_order)
            else:
                logging.error("Error retrieving trade details from live_store")

        elif msg.msg_type == Msg.UPDATE_ENTRY:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.update_trade(
                trade
            )  # Updating trade into live_store
            logging.info(
                "Update request received for entry order..."
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )

            if trade != None:
                entry_order = self.order_state_monitor.get_order(
                    trade.trade_id, self.user_id, OrderCategory.ENTRY_ORDER
                )
                if entry_order != None:
                    self.__modify_order(trade, entry_order)
            else:
                logging.error("Error retrieving trade details from live_store")

        elif msg.msg_type == Message.BROKER_ORDER_UPDATE:
            logging.info(f"Received new update for the order user {self.user_id}")
            self.__process_order_update(msg.data)

    def __process_order_update(self, data):
        current_order, prev_order = (
            self.order_state_monitor.build_current_previous_orders(
                self.user, data, False
            )
        )
        if current_order != None:
            self.order_manager.process_order_update(
                prev_order, current_order, self.__order_update_response_handler
            )  # ASYNC
        else:
            logging.info(
                f"Order_Update not processed for the order " + data["order_id"]
            )

    def __order_update_response_handler(self, response: OrderResponse):

        try:
            if response.success:
                order: Order = response.order
                print(
                    "Update Order Response Received for order_id: "
                    + str(order.order_id)
                )
                if response.result == OrderExecutionState.COMPLETED_ORDER:
                    logging.info(
                        f"Order execution is complete for the order = {order.order_id}"
                    )
                elif response.result == OrderExecutionState.PARTIALLY_FILLED:
                    logging.info(
                        f"Order is being partially filled for the order = {order.order_id}"
                    )
                elif (
                    response.result == OrderExecutionState.UPDATE_TO_BIDASK
                ):  # update to bid/ask
                    logging.info(
                        f"Monitoring the order, {order.order_id} for filling it at best bid/ask"
                    )
                    self.order_state_monitor.update_to_bidask(order)
                elif (
                    response.result == OrderExecutionState.UPDATE_TO_MARKET
                ):  # update to market
                    logging.info(f"The order {order.order_id} is still open")
                    self.order_state_monitor.update_to_market(order)
                else:
                    logging.info(f"Update Order - WORKING OK!!!")

                # print('ORDER_UPDATE : ' + order.serialize())
                self.event_feeder({"ORDER": order.serialize()})
                # DB save order updates
                self.order_state_monitor.save(order)

                if (
                    response.result == OrderExecutionState.COMPLETED_ORDER
                    and order.order_status == OrderStatus.COMPLETE
                    and order.category == OrderCategory.ENTRY_ORDER
                ):
                    logging.info(
                        f"Initiating SL_ORDER placement for order : {order.order_id}"
                    )
                    sl_trade: Trade = self.order_state_monitor.get_trade(order)
                    if sl_trade.has_stoploss == True:
                        logging.info(
                            f"Entry order execution is complete / Now place SL order = {order.order_id}"
                        )
                        self.__place_order(sl_trade, OrderCategory.SL_ORDER)
            else:
                # Add some reference user id
                logging.error(f"Order execution failed")
                self.event_feeder({"ORDER_ERROR": response.message})
        except Exception as e:
            logging.error("Order update failed: %s", str(e))
            self.event_feeder({"ORDER_ERROR": str(e)})

    def __place_order(self, trade: Trade, order_category: OrderCategory):
        logging.warning("place_order %s" + trade.tradingsymbol)

        oip = OrderInputParams(
            trade.tradingsymbol, self.user.getId(), trade.trade_id, trade.strategy_id
        )
        oip.isFnO = trade.is_futures or trade.is_options

        if oip.isFnO:
            oip.exchange = "NFO"
            oip.segment = Segment.FNO

        oip.product_type = trade.product_type
        oip.qty = trade.requested_qty

        if order_category == OrderCategory.ENTRY_ORDER:
            logging.info(f"Placing entry order for user {self.user_id}")
            oip.price = trade.entry
            oip.direction = trade.direction
            oip.order_type = trade.entry_order_type
        elif order_category == OrderCategory.SL_ORDER:
            logging.info(f"Placing stop-loss order for user {self.user_id}")
            oip.price = trade.stop_loss
            oip.direction = TradeManager.__reverse_trade_direction(trade.direction)
            oip.order_type = trade.sl_order_type
        elif order_category == OrderCategory.TARGET_ORDER:
            logging.info(f"Placing target order for user {self.user_id}")
            oip.price = trade.target
            oip.direction = TradeManager.__reverse_trade_direction(trade.direction)
            oip.order_type = trade.target_order_type

        # if oip.order_type == OrderType.LIMIT:
        #     # TODO : Check if the entry is matching the intraday execution range
        #     # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
        #     pass
        oip.trigger_price = self.__get_trigger_price(
            oip.price, oip.direction, oip.order_type, oip.isFnO
        )
        self.order_manager.placeOrder(oip, self.__place_order_response_handler)  # ASYNC

    def __place_order_response_handler(self, response: OrderResponse):
        try:
            if response.success:
                order: Order = response.order
                print(
                    "Place order Response Received for order_id: " + str(order.order_id)
                )

                if not self.order_state_monitor.is_order_exist(order):
                    self.order_state_monitor.put(self.user, order, False)
                    self.event_feeder({"ORDER": order.serialize()})
                    # DB_OPERATION SHOULD BE MOVED TO SEPARATE THREAD
                    # order.save()
                    # self.order_state_monitor.save(order)
                else:
                    logging.info("Order Already exist :  %s", order.order_id)

                logging.info(
                    "Execute trade successful for trade %s",
                    order.trade_id,
                )
            else:
                # TODO Sankar: Telegram message, with high priority - RETRY IMPLEMENTATION
                self.event_feeder({"ORDER_ERROR": response.message})
                logging.error("Order placing error - KiteException!!!")
        except Exception as e:
            logging.error("Order place failed: %s", str(e))
            self.event_feeder({"ORDER_ERROR": str(e)})

    def __modify_order(self, trade: Trade, order: Order):
        logging.info(
            f"Modifying order_id : {order.order_id} | order_category : {order.category}"
        )

        _omp = OrderModifyParams()

        is_fno = (
            True if (trade.is_futures == True or trade.is_options == True) else False
        )
        if order.category == OrderCategory.ENTRY_ORDER:
            _omp.newOrderType = trade.entry_order_type
            _omp.newPrice = trade.entry
            direction = trade.direction
        elif order.category == OrderCategory.SL_ORDER:
            _omp.newOrderType = trade.sl_order_type
            _omp.newPrice = trade.stop_loss
            direction = TradeManager.__reverse_trade_direction(trade.direction)
        elif order.category == OrderCategory.TARGET_ORDER:
            _omp.newOrderType = trade.target_order_type
            _omp.newPrice = trade.target
            direction = TradeManager.__reverse_trade_direction(trade.direction)

        _omp.newPrice = order.price

        # TODO:
        # 1. Global markets accept fractional lots. Needs to be revisted
        # 2. The order quantity can be changed by the trade,
        #    this logic assumes the same trade quantity from previous order in history.

        _omp.newQty = int(order.quantity)
        _omp.newTriggerPrice = self.__get_trigger_price(
            _omp.newPrice, direction, _omp.newOrderType, is_fno
        )

        # if _omp.newOrderType == OrderType.LIMIT:
        #     # TODO : Check if the entry is matching the intraday execution range
        #     # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
        #     pass

        logging.warning(f"Modifying order.. : {order.order_id}")
        self.order_manager.modifyOrder(
            order, _omp, self.__modify_order_response_handler
        )  # ASYNC

    def __modify_order_response_handler(self, response: OrderResponse):
        if response.success:
            order: Order = response.order
            # order.last_order_update_timestamp = Utils.getEpoch()

            # self.order_state_monitor.put(self.user, order, False)
            self.event_feeder({"ORDER": order.serialize()})
            logging.info(f"Modify order successful : {order.order_id}")

            # ####### DB UPDATE #########
            # order.save()
            self.order_state_monitor.save(order)
        else:
            logging.error(f"Error in modifying an order")  # : {order.order_id}")
            self.event_feeder({"ORDER_ERROR": response.message})

    def __reverse_trade_direction(direction):
        return Direction.LONG if direction == Direction.SHORT else Direction.SHORT

    def __get_trigger_price(self, price, direction, order_type, is_fno=True):
        trigger_price = float(0.0)
        # Trigger price is only for SL-L & SL-M orders. Market & Limit orders has only price.
        if order_type == OrderType.SL_LIMIT:  # Stoploss-limit order
            if is_fno == True:
                limit_pct = SL_L_RANGE_OPTIONS
            # elif oip.is_futures == True:
            #    limit_pct = SL_L_RANGE_FUTURES
            else:
                limit_pct = SL_L_RANGE_OTHERS

            trigger_range = price * (limit_pct / 100)
            trigger_price = (
                (price - trigger_range)
                if direction is Direction.LONG
                else (price + trigger_range)
            )
        elif order_type == OrderType.SL_MARKET:  # Stoploss-market order
            trigger_price = price

        return self.__get_rounddown_value_of_tick(trigger_price, 0.05)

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

    ###### EVENT-PROCESSOR THREAD ######

    ###### ORDER-MONITOR-PROCESSOR THREAD ######
    def order_waittime_passed(self, order: Order, tick_data, is_market_order):
        print("Order waittime passed  for order: " + str(order.order_id))
        osp = order
        if not osp.order_status in self.order_manager.TERMINAL_STATES:  # NEED REFACTOR
            if tick_data is not None and not is_market_order:
                logging.warning("Changing the order_type to LIMIT")
                if osp.transaction_type == "BUY":
                    best_price, qty = self.__get_best_bid(tick_data, level=0)
                elif osp.transaction_type == "SELL":
                    best_price, qty = self.__get_best_ask(tick_data, level=0)
                osp.order_type = OrderType.LIMIT
            else:
                logging.warning("Changing the order_type to MARKET")
                if tick_data is None:
                    logging.error(
                        f"Error getting tick data for the symbol {osp.tradingsymbol}"
                    )
                # TODO: Hari to look into this. Make it market order?
                best_price = 0.0
                osp.order_type = OrderType.MARKET

            osp.price = best_price
            logging.warning(
                "****** MODIFY ORDER CALL ******"
            )  #: New order parameters : ' + str(osp.__dict__))
            # Hari-Review: Why is it two modify order method?
            self.order_manager.modifyOrderTemp(
                osp, self.__modify_order_response_handler
            )  # ASYNC

    def __get_best_bid(self, data, level):
        return (
            data["depth"]["buy"][level]["price"],
            data["depth"]["buy"][level]["quantity"],
        )

    def __get_best_ask(self, data, level):
        return (
            data["depth"]["sell"][level]["price"],
            data["depth"]["sell"][level]["quantity"],
        )


###### ORDER-MONITOR-PROCESSOR THREAD ######
