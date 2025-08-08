from collections import defaultdict, deque
import logging, threading, time
from qb_utilities.constants.Direction import Direction
from qb_utilities.constants.Msg import Msg
from qb_utilities.constants.OrderCategory import OrderCategory
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.constants.OrderType import OrderType
from qb_utilities.constants.Segment import Segment
from qb_utilities.orders.order import Order
from qb_utilities.orders.order_input_params import OrderInputParams
from qb_utilities.orders.order_modify_params import OrderModifyParams
from qb_utilities.pubsub.subscriber_oms_strategy import Subscriber
from qb_utilities.trade.trade import Trade
from order_state_monitor import OrderStateMonitor
from utils import (
    OrderStateUpdateMessage,
    OrderCancelMessage,
    noop_event_feeder,
    CancelType,
)
from order_management.BaseOrderManager import OrderResponse, OrderExecutionState


class TradeManager:

    def __init__(self, user_session, event_processor, order_manager):
        self.user = user_session
        self.event_processor = event_processor
        self.order_manager = order_manager
        (self.range_options, self.range_futures, self.range_others) = (
            self.order_manager.get_ranges()
        )

        self.user_id = self.user.getId()
        self.user_name = self.user.getName()
        self.order_completion_dict = {}
        self.orders_history = {}
        self.event_feeder = noop_event_feeder
        self.pending_updates = defaultdict(deque)
        self.pending_lock = threading.Lock()
        logger_name = f"trade_manager-{self.user_id}"
        self.logger = logging.getLogger(logger_name)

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

        self.logger.warning(
            "{%s} user subcribed : %s", self.user_name, str(data.__dict__)
        )
        order_message = [self.user, msg]
        self.event_processor.put_message(order_message)
        # self.event_feeder({'account_id' : self.user_name, 'strategy_data' : data.__dict__})

    ###### WEB-HOOK RECEIVER THREAD ######
    def on_order_state_update(self, data):
        order_state_message = [self.user, OrderStateUpdateMessage(data)]
        self.event_processor.put_message(order_state_message)
        # self.logger.warning(data)

    def user_cancel_order(self, data):
        order_state_message = [self.user, OrderCancelMessage(data, CancelType.SINGLE)]
        self.event_processor.put_message(order_state_message)

    ###### EVENT-PROCESSOR THREAD ######
    def handle_order_events(self, msg):
        self.logger.info(f"**** Msg Type **** {msg.msg_type}")
        if msg.msg_type == Msg.NEW_TRADE:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.add_trade(trade)  # Inserting trade into live_store
            self.logger.warning(
                "New trade received for User : "
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )
            self.__place_order(trade, OrderCategory.ENTRY_ORDER)

        elif msg.msg_type == Msg.UPDATE_STOPLOSS:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.logger.debug(
                f"[handle_order_events] Loaded UPDATE_STOPLOSS: {trade.__dict__}"
            )
            self.order_state_monitor.update_trade(
                trade
            )  # Updating trade into live_store
            self.logger.info(
                "Update stop loss request received..."
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )

            if trade != None:
                trade_id = trade.trade_id
                print("STOP_LOSS UPDATE -> Trade id: ", trade_id)
                print("STOP_LOSS UPDATE -> self.user_id: ", self.user_id)
                print(
                    "STOP_LOSS UPDATE -> OrderCategory.SL_ORDER: ",
                    OrderCategory.SL_ORDER,
                )
                sl_order = self.order_state_monitor.get_order(
                    trade_id, self.user_id, OrderCategory.SL_ORDER
                )
                if sl_order != None:
                    # Hari-Review: We are updating the memory before the modification is successful.
                    self.logger.error("SL_Order entry order found")
                    sl_order.price = trade.stop_loss
                    sl_order.order_type = trade.sl_order_type
                    self.__modify_order(trade, sl_order)
                else:
                    self.logger.error("SL_Order entry order not found")
                    self.logger.warning(
                        f"[handle_order_events] SL_Order not found for trade_id={trade.trade_id}."
                    )
                    if trade.has_stoploss:
                        self.logger.warning(
                            f"[handle_order_events] Trade has stoploss. Placing new SL_ORDER."
                        )
                    else:
                        self.logger.warning(
                            f"[handle_order_events] Trade does not have stoploss. Skipping SL_ORDER."
                        )
            else:
                self.logger.error("Error retrieving trade details from live_store")

        elif msg.msg_type == Msg.UPDATE_ENTRY:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.update_trade(
                trade
            )  # Updating trade into live_store
            self.logger.info(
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
                    self.logger.error(
                        f"Error retrieving entry order for {trade.trade_id}"
                    )
            else:
                self.logger.error("Error retrieving trade details from live_store")

        elif msg.msg_type == Msg.CANCEL_TRADE:
            trade = Trade()
            trade.load_from_dict(msg.trade)
            self.order_state_monitor.update_trade(trade)  # update trade into live_store
            self.logger.info(
                "Cancel trade request received from MLE ..."
                + str(self.user_id)
                + " "
                + str(trade.trade_id)
            )

            if trade != None:
                entry_order: Order = self.order_state_monitor.get_order(
                    trade.trade_id, self.user_id, OrderCategory.ENTRY_ORDER
                )
                sl_order: Order = self.order_state_monitor.get_order(
                    trade.trade_id, self.user_id, OrderCategory.SL_ORDER
                )
                target_order: Order = self.order_state_monitor.get_order(
                    trade.trade_id, self.user_id, OrderCategory.TARGET_ORDER
                )

                if entry_order != None:
                    if entry_order.order_status == OrderStatus.COMPLETE:
                        if sl_order != None and (
                            sl_order.order_status == OrderStatus.OPEN
                            or sl_order.order_status == OrderStatus.TRIGGER_PENDING
                        ):
                            self.logger.info(
                                f"Sending SL order {sl_order.order_id} for completions"
                            )
                            self.order_state_monitor.update_to_limit(sl_order)
                        if target_order != None and (
                            target_order.order_status == OrderStatus.OPEN
                            or target_order.order_status == OrderStatus.TRIGGER_PENDING
                        ):
                            self.logger.info(
                                f"Sending TARGET order {target_order.order_id} for cancellation"
                            )
                            self.__cancel_order(target_order)

                    elif entry_order.order_status == OrderStatus.TRIGGER_PENDING:
                        self.logger.info(
                            f"Sending ENTRY order {entry_order.order_id} for cancellation"
                        )
                        self.__cancel_order(entry_order)
                else:
                    self.logger.info(
                        f"NO Entry order found for trade_id {trade.trade_id} for cancellation"
                    )

            else:
                self.logger.error("Error retrieving trade details from live_store")

        elif msg.msg_type == Msg.CANCEL_ORDER:
            msg: OrderCancelMessage = msg
            if msg.cancel_type == CancelType.SINGLE:
                cancel_order_id = msg.data["order_id"]
                self.logger.info(
                    f"Cancel request received for order_id {cancel_order_id} by Q-BLOX"
                )
                cancel_order: Order = self.order_state_monitor.get_order_by_id(
                    cancel_order_id
                )
                self.__cancel_order_trigger(cancel_order)
            elif msg.cancel_type == CancelType.USER:
                user = self.user_id
                # Cancel all orders belongs to that user
            elif msg.cancel_type == CancelType.STRATEGY:
                strategy = msg.data["strategy_id"]
                # Cancel all orders belongs to that strategy

        elif msg.msg_type == Msg.BROKER_ORDER_UPDATE:
            self.logger.info(f"Received new update for the order user {self.user_id}")
            self.__process_order_update(msg.data)

    def __cancel_order_trigger(self, cancel_order: Order):
        self.logger.info(f"Cancel order trigger entered ...")
        entry_order: Order = cancel_order
        if cancel_order.category != OrderCategory.ENTRY_ORDER:
            entry_order: Order = self.order_state_monitor.get_order(
                cancel_order.trade_id, cancel_order.user_id, OrderCategory.ENTRY_ORDER
            )

        if entry_order.order_status == OrderStatus.COMPLETE:
            self.logger.info(
                f"Cancelling only {cancel_order.category} order {cancel_order.order_id}"
            )  # Covers both SL & TARGET order
            if cancel_order.category == OrderCategory.SL_ORDER:
                self.event_feeder(
                    {
                        "ORDER_INFO": f"Trade {cancel_order.trade_id} is orphaned - SL ORDER CANCELLED - HIGH RISK"
                    }
                )
                # self.__cancel_order(cancel_order)
                self.order_state_monitor.update_to_limit(cancel_order)
            elif cancel_order.category == OrderCategory.TARGET_ORDER:
                self.event_feeder(
                    {
                        "ORDER_INFO": f"Trade {cancel_order.trade_id} is orphaned - TARGET ORDER CANCELLED FROM BROKER"
                    }
                )
                self.__cancel_order(cancel_order)

        elif (
            entry_order.order_status == OrderStatus.TRIGGER_PENDING
            or entry_order.order_status == OrderStatus.OPEN
        ):
            self.logger.info(
                f"Sending ENTRY order {entry_order.order_id} for cancellation from {entry_order.order_status}"
            )
            self.__cancel_order(entry_order)

    def __process_order_update(self, data):

        order_id = data["order_id"]
        start_time = time.time()

        with self.pending_lock:
            lock_acquired_time = time.time()
            wait_time_ms = (lock_acquired_time - start_time) * 1000
            if wait_time_ms > 100:  # You can tune this threshold
                self.logger.warning(
                    f"[{order_id}] pending_lock held for {wait_time_ms:.2f} ms before acquiring in __process_order_update"
                )
            if not self.order_state_monitor.is_order_exist(order_id):
                self.logger.info(f"Adding pending update for order_id: {order_id}")
                self.pending_updates[order_id].append(data)
                return

        self.__flush_pending_updates(order_id)

        current_order, prev_order = (
            self.order_state_monitor.build_current_previous_orders(self.user, data)
        )
        if current_order != None:
            self.order_manager.process_order_update(
                prev_order, current_order, self.__order_update_response_handler
            )  # ASYNC
        else:
            self.logger.info(
                f"Order_Update not processed for the order {data['order_id']}"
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
                    self.logger.info(
                        f"Order execution is complete for the order = {order.order_id}"
                    )
                elif response.result == OrderExecutionState.PARTIALLY_FILLED:
                    self.logger.info(
                        f"Order is being partially filled for the order = {order.order_id}"
                    )
                elif (
                    response.result == OrderExecutionState.UPDATE_TO_LIMIT
                ):  # update to bid/ask
                    self.logger.info(
                        f"Monitoring the order, {order.order_id} for filling it at best bid/ask"
                    )
                    self.order_state_monitor.update_to_limit(order)
                elif (
                    response.result == OrderExecutionState.UPDATE_TO_MARKET
                ):  # update to market
                    self.logger.info(f"The order {order.order_id} is still open")
                    self.order_state_monitor.update_to_market(order)
                elif response.result == OrderExecutionState.LIMIT_ORDER:
                    self.logger.info(
                        f"The order {order.order_id} is a LIMIT ORDER so follow limit order excution flow.."
                    )
                    if order.tag[1] != "F":
                        self.order_state_monitor.enable_limit_order_monitoring(order)
                elif response.result == OrderExecutionState.MARKET_ORDER:
                    self.logger.info(
                        f"The order {order.order_id} is a MARKET ORDER so do nothing"
                    )
                else:
                    self.logger.info(
                        f"Order execution -  DO NOTHING STATE !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!! REVISIT THE ORDER FLOW"
                    )

                self.logger.info(
                    f"Checking order data successful - order_update_response_handler: {vars(order)} "
                )
                self.event_feeder({"ORDER": order.serialize()})

                # DB save order updates
                self.order_state_monitor.save(order)

                if (
                    response.result == OrderExecutionState.COMPLETED_ORDER
                    and order.order_status == OrderStatus.COMPLETE
                    and order.category == OrderCategory.ENTRY_ORDER
                ):
                    self.logger.info(
                        f"Initiating SL_ORDER placement for order : {order.order_id}"
                    )
                    sl_trade: Trade = self.order_state_monitor.get_trade(order)
                    if sl_trade.has_stoploss:
                        self.logger.info(
                            f"Entry order execution is complete / Now place SL order = {order.order_id}"
                        )
                        self.__place_order(sl_trade, OrderCategory.SL_ORDER)
            else:
                # Add some reference user id
                self.logger.error(f"Order execution failed")
                self.event_feeder({"ORDER_ERROR": response.message})
        except Exception as e:
            self.logger.error("Order update failed: %s", str(e))
            self.event_feeder({"ORDER_ERROR": str(e)})

    def __place_order(self, trade: Trade, order_category: OrderCategory):
        self.logger.warning("place_order %s" + trade.tradingsymbol)

        oip = OrderInputParams(
            order_category,
            trade.tradingsymbol,
            self.user.getId(),
            trade.trade_id,
            trade.strategy_id,
            trade.trading_token,
            trade.force_fill,
        )
        oip.isFnO = trade.is_futures or trade.is_options

        if oip.isFnO:
            oip.exchange = "NFO"
            oip.segment = Segment.FNO

        oip.product_type = trade.product_type
        oip.qty = trade.requested_qty

        if order_category == OrderCategory.ENTRY_ORDER:
            self.logger.info(f"Placing entry order for user {self.user_id}")
            oip.price = trade.entry
            oip.direction = trade.direction
            oip.order_type = trade.entry_order_type
        elif order_category == OrderCategory.SL_ORDER:
            self.logger.info(f"Placing stop-loss order for user {self.user_id}")
            oip.price = trade.stop_loss
            oip.direction = TradeManager.__reverse_trade_direction(trade.direction)
            oip.order_type = trade.sl_order_type
        elif order_category == OrderCategory.TARGET_ORDER:
            self.logger.info(f"Placing target order for user {self.user_id}")
            oip.price = trade.target
            oip.direction = TradeManager.__reverse_trade_direction(trade.direction)
            oip.order_type = trade.target_order_type

        # if oip.order_type == OrderType.LIMIT:
        #     # TODO : Check if the entry is matching the intraday execution range
        #     # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
        #     pass
        oip.trigger_price = self.__get_trigger_price(
            trade.trigger_percentage, oip.price, oip.direction, oip.order_type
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
                    self.order_state_monitor.put(self.user, order)
                    self.event_feeder({"ORDER": order.serialize()})
                    self.__flush_pending_updates(order.order_id)
                else:
                    self.logger.error("Order Already exist :  %s", order.order_id)

                self.logger.info(
                    "Execute trade successful for trade %s",
                    order.trade_id,
                )
            else:
                self.event_feeder({"ORDER_ERROR": response.message})
                self.logger.error("Order placing error - KiteException!!!")
        except Exception as e:
            self.logger.error("Order place failed: %s", str(e))
            self.event_feeder({"ORDER_ERROR": self.user_name + " : " + str(e)})

    def __flush_pending_updates(self, order_id):
        with self.pending_lock:
            if order_id not in self.pending_updates:
                return
            self.logger.info(f"Flushing pending updates for order_id: {order_id}")
            updates = self.pending_updates.pop(order_id)

            while updates:
                update_data = updates.popleft()
                self.logger.info(f"Processing pending update: {update_data}")
                current_order, prev_order = (
                    self.order_state_monitor.build_current_previous_orders(
                        self.user, update_data
                    )
                )
                if current_order:
                    self.order_manager.process_order_update(
                        prev_order, current_order, self.__order_update_response_handler
                    )

    def __modify_order(self, trade: Trade, order: Order):
        self.logger.info(
            f"Modifying order_id : {order.order_id} | order_category : {order.category}"
        )

        _omp = OrderModifyParams()

        # is_fno = (
        #     True if (trade.is_futures == True or trade.is_options == True) else False
        # )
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

        # TODO:
        # 1. Global markets accept fractional lots. Needs to be revisted
        # 2. The order quantity can be changed by the trade,
        #    this logic assumes the same trade quantity from previous order in history.

        _omp.newQty = int(order.quantity)
        _omp.newTriggerPrice = self.__get_trigger_price(
            trade.trigger_percentage, _omp.newPrice, direction, _omp.newOrderType
        )
        # _omp.newTriggerPrice = TradeHandle.get_trigger_price(_omp.newPrice, direction, is_fno)

        # if _omp.newOrderType == OrderType.LIMIT:
        #     # TODO : Check if the entry is matching the intraday execution range
        #     # https://support.zerodha.com/category/trading-and-markets/margin-leverage-and-product-and-order-types/articles/what-is-f-o-execution-range-and-why-do-some-open-orders-outside-f-o-execution-range-get-cancelled
        #     pass

        self.logger.warning(f"Modifying order.. : {order.order_id}")
        self.order_manager.modifyOrder(
            order, _omp, self.__modify_order_response_handler
        )  # ASYNC

    def __modify_order_response_handler(self, response: OrderResponse):
        if response.success:
            order: Order = response.order
            # order.last_order_update_timestamp = Utils.getEpoch()

            # self.order_state_monitor.put(self.user, order, False)
            # self.event_feeder({"ORDER": order.serialize()})
            self.logger.info(f"Modify order successful : {order.order_id}")
            self.logger.info(f"Checking order data successful: {order} ")
            self.logger.info(f"Checking order data successful: {vars(order)} ")

            # ####### DB UPDATE #########
            # order.save()
            # self.order_state_monitor.save(order)
        else:
            self.logger.error(f"Error in modifying an order")  # : {order.order_id}")
            self.event_feeder(
                {"ORDER_ERROR": self.user_name + " : " + response.message}
            )

    def __cancel_order(self, order: Order):
        self.logger.info(
            f"Cancelling order_id : {order.order_id} | order_category : {order.category}"
        )
        self.order_manager.cancelOrder(
            order, self.__cancel_order_response_handler
        )  # ASYNC

    def __cancel_order_response_handler(self, response: OrderResponse):
        if response.success:
            order: Order = response.order

            # self.order_state_monitor.put(self.user, order, False)
            self.event_feeder({"ORDER": order.serialize()})
            self.logger.info(f"Cancel order successful : {order.order_id}")

            # ####### DB UPDATE #########
            # order.save()
            self.order_state_monitor.save(order)
        else:
            self.logger.error(f"Error in cancelling an order")  # : {order.order_id}")
            self.event_feeder(
                {"ORDER_ERROR": self.user_name + " : " + response.message}
            )

    ###### EVENT-PROCESSOR THREAD ######

    ###### ORDER-MONITOR-PROCESSOR THREAD ######
    def order_waittime_passed(self, order: Order, tick_data):
        print("Order waittime passed  for order: " + str(order.order_id))
        osp = order
        if not osp.order_status in self.order_manager.TERMINAL_STATES:  # NEED REFACTOR
            if osp.order_type == OrderType.LIMIT:
                self.logger.warning("Executing LIMIT order from order_waittime_passed")
                if osp.transaction_type == "BUY":
                    best_price, qty = self.__get_best_bid(tick_data, level=0)
                elif osp.transaction_type == "SELL":
                    best_price, qty = self.__get_best_ask(tick_data, level=0)
            else:  # else its a market order
                self.logger.warning("Executing MARKET order from order_waittime_passed")
                if tick_data is None:
                    self.logger.error(
                        f"Error getting tick data for the symbol {osp.tradingsymbol}"
                    )
                best_price = 0.0
                # osp.order_type = OrderType.MARKET

            osp.price = best_price
            self.logger.warning(
                "****** MODIFY ORDER CALL ******"
            )  #: New order parameters : ' + str(osp.__dict__))
            _omp = OrderModifyParams(
                price=osp.price,
                order_type=osp.order_type,
                quantity=osp.quantity,
                trigger_price=osp.trigger_price,
            )
            self.order_manager.modifyOrder(
                osp, _omp, self.__modify_order_response_handler
            )  # ASYNC

    def limit_order_handler(self, order: Order, tick_data):
        self.logger.info(
            self.user_name
            + " : "
            + "Entering limit order handler : "
            + str(order.order_id)
        )
        buy_check = lambda ltp, order_price: ltp <= order_price
        sell_check = lambda ltp, order_price: ltp >= order_price
        ltprice = tick_data["ltp"]

        if order.order_type == OrderType.LIMIT and ltprice != None:
            check = buy_check if order.transaction_type == "BUY" else sell_check
            if check(ltprice, order.price):
                self.logger.info(f"Best price found for the limit order is : {ltprice}")
                self.order_state_monitor.move_limit_order_waittime_check(order)

    ###### ORDER-MONITOR-PROCESSOR THREAD ######

    ###### UTILITY FUNCTIONS ######

    def __reverse_trade_direction(direction):
        return Direction.LONG if direction == Direction.SHORT else Direction.SHORT

    def __get_trigger_price(self, trigger_percentage, price, direction, order_type):
        trigger_price = float(0.0)
        # Trigger price is only for SL-L & SL-M orders. Market & Limit orders has only price.
        if order_type == OrderType.SL_LIMIT:  # Stoploss-limit order
            trigger_range = price * (trigger_percentage / 100)
            trigger_price = (
                (price - trigger_range)
                if direction == Direction.LONG
                else (price + trigger_range)
            )
        elif order_type == OrderType.SL_MARKET:  # Stoploss-market order
            trigger_price = price

        return self.__get_rounddown_value_of_tick(trigger_price)

    def __get_rounddown_value_of_tick(self, price):
        if price <= 15000:
            tick_size = 0.05
        elif price <= 30000:
            tick_size = 0.10
        else:
            tick_size = 0.20

        if price % tick_size == 0:
            return round(price, 2)

        else:
            rounded = (price // tick_size) * tick_size
            return round(rounded, 2)

    def __get_roundup_value_of_tick(self, price, tick_size):
        if price % tick_size == 0:
            return price
        else:
            return (price // tick_size) + 1 * tick_size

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

    ###### UTILITY FUNCTIONS ######
