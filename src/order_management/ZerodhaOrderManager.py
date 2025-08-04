import datetime
import logging
import random
import time

from kiteconnect.exceptions import KiteException
from qb_utilities.constants.Direction import Direction
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.constants.OrderType import OrderType
from qb_utilities.constants.OrderCategory import OrderCategory
from qb_utilities.constants.ProductType import ProductType
from qb_utilities.orders.order import Order
from qb_utilities.orders.order_input_params import OrderInputParams
from qb_utilities.orders.order_modify_params import OrderModifyParams
from qb_utilities.utils.utils import Utils
from qb_utilities.trade.trade import Trade

from .support.TradeOrders import TradeOrders
from .BaseOrderManager import BaseOrderManager, OrderResponse, OrderExecutionState
import threading
from .order_history import OrderHistory


class ZerodhaRequest:
    def __init__(self, handle):
        self.callback = None
        self.user = None
        self.kite_handle = handle

        # SHOULD BE MOVED OUT LATER
        self.orders_history = {}

    def placeOrderAsync(self, user, params, callback):
        self.user = user
        self.callback = callback
        threading.Thread(target=self.__place_order, args=params).start()

    def orderUpdateAsync(self, user, params, callback):
        self.user = user
        self.callback = callback
        threading.Thread(target=self.__order_update, args=params).start()

    def modifyOrderAsync(self, user, params, callback):
        self.user = user
        self.callback = callback
        threading.Thread(target=self.__modify_order, args=params).start()

    def cancelOrderAsync(self, user, params, callback):
        self.user = user
        self.callback = callback
        threading.Thread(target=self.__cancel_order, args=params).start()

    def __place_order(self, oip: OrderInputParams):
        logging.warning("ZERODHA : Going to place order with params %s", oip)
        logging.info(f"#### {self.kite_handle} ####")
        try:
            tag = (str(oip.category[0]) + ("F" if getattr(oip, "force_fill_limit_order", False) else "N") + str(oip.trade_id[-12:]))
            order_id = self.kite_handle.place_order(
                variety=self.kite_handle.VARIETY_REGULAR,
                exchange=self.kite_handle.EXCHANGE_NFO,  # if oip.isFnO == True else self.kite_handle.EXCHANGE_NSE,
                tradingsymbol=oip.tradingsymbol,
                transaction_type=self.convertToBrokerDirection(oip.direction),
                quantity=oip.qty,
                price=oip.price,
                trigger_price=oip.trigger_price,
                product=oip.product_type,
                order_type=self.convertToBrokerOrderType(oip.order_type),                
                #tag=(str(oip.category[0]) + str(oip.trade_id[-12:])),
                tag= tag
            )
            
            order = Order(oip)
            order.order_id = order_id
            order.instrument_token = oip.instrument_token
            order.order_place_timestamp = Utils.getEpoch()
            order.last_order_update_timestamp = Utils.getEpoch()
            order.tag = tag 
            logging.warning(f"Order placed successfully, order_id = {order_id}")

            if self.callback != None:
                self.callback(OrderResponse(self.user, order))

        except KiteException as e:
            error = str(e.code) + " " + e.args[0]
            logging.error(error)
            if self.callback != None:
                self.callback(OrderResponse(self.user, msg=error))
            # raise KiteException(e)

    def __order_update(self, order_previous: Order, order_current: Order):
        result = OrderExecutionState.DO_NOTHING 
        logging.warning("Going to UPDATE order with params")

        if order_previous != None:
            order_updated = order_previous
        else:
            order_updated = order_current

        try:
            # #THIS NEEDS TO BE DISCUSSED WITH - HARI
            # trade: Trade = TradeOrders.get_live_trade_object_from_orderid(ocr_id, user_id)

            if order_previous != None:  # trade is not None:
                logging.info(
                    "Received status = "
                    + order_current.order_status
                    + " Previous status = "
                    + order_previous.order_status
                )  # + " " + str(self.symboltoCMPMap[self.trading_symbol]))

                if order_previous.order_status in ZerodhaOrderManager.TERMINAL_STATES:
                    # do nothing
                    logging.info(
                        "order state received out of sync for an already "
                        + order_previous.order_status
                        + " state."
                    )
                    result = OrderExecutionState.COMPLETED_ORDER

                elif order_current.order_status == OrderStatus.TRIGGER_PENDING:
                    if order_previous.order_status == order_current.order_status:
                        # The current and previous state can be TRIGGER_PENDING when the orders are partially filled.
                        logging.info(
                            "New update to the order " + str(order_previous.order_id)
                        )
                    order_updated = self.check_for_updates_in_order_status(
                        order_current, order_previous, True
                    )
                    result = OrderExecutionState.PARTIALLY_FILLED

                elif order_current.order_status == OrderStatus.OPEN:

                    if (order_previous.order_status == OrderStatus.TRIGGER_PENDING or order_previous.order_status == OrderStatus.CREATED):
                        
                        if (order_previous.order_type == OrderType.SL_LIMIT):
                            # If current status is OPEN and previous status is TRIGGER_PENDING it denotes that a trigger price
                            # is hit and the market is changing to the state OPEN. While changing to OPEN it also converts the
                            # SL_LIMIT order type to LIMIT.

                            logging.info("Either Tranformed-LIMIT Order excution detected ... 3")
                            order_updated = self.check_for_updates_in_order_status(order_current, order_previous, True)
                            result = OrderExecutionState.UPDATE_TO_LIMIT
                            
                        elif (order_previous.order_type == OrderType.LIMIT and order_current.order_type == OrderType.LIMIT):
                            logging.info("LIMIT Order excution detected ... 2")
                            order_updated = self.check_for_updates_in_order_status(order_current, order_previous, True)
                            result = OrderExecutionState.LIMIT_ORDER

                    if (order_previous.order_status == OrderStatus.UPDATE):
                        logging.info(f" checking limit order update  !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!")
                        order_updated = self.check_for_updates_in_order_status(order_current, order_previous, True)




                    elif order_previous.order_status == OrderStatus.OPEN:

                        # This routine is written with an expectation that when an order in TRIGGER PENDING state is
                        # changed to OPEN state, and is not filled even after
                        # ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME a new limit price is given for the order.
                        # At that time status is changed to OPEN. Again if that new limit price is not filled for
                        # above said wait time the below routine should execute it in MARKET order.

                        logging.info("Either LIMIT/TranformedLIMIT Order excution detected ... 4")
                        order_updated = self.check_for_updates_in_order_status(order_current, order_previous, True)
                        result = OrderExecutionState.UPDATE_TO_MARKET

                elif order_current.order_status == OrderStatus.UPDATE:
                    if order_previous.order_status == OrderStatus.OPEN:
                        logging.info(
                            str(order_previous.order_id) + " Changes in an open order"
                        )
                        order_updated = self.check_for_updates_in_order_status(
                            order_current, order_previous, False
                        )

                    elif order_previous.order_status == OrderStatus.TRIGGER_PENDING:
                        logging.info(
                            str(order_previous.order_id)
                            + " Change in trigger price/change in order type"
                        )
                        order_updated = self.check_for_updates_in_order_status(
                            order_current, order_previous, False
                        )

                elif order_current.order_status in ZerodhaOrderManager.TERMINAL_STATES:
                    logging.warning(
                        "Lifespan of "
                        + str(order_previous.order_id)
                        + " is over with the state "
                        + str(order_current.order_status)
                    )
                    logging.warning("Killing the thread")
                    order_updated = self.check_for_updates_in_order_status(
                        order_current, order_previous, True
                    )
                    result = OrderExecutionState.COMPLETED_ORDER

                # High risk errors, which should not happen often
                elif (
                    order_current.order_status
                    in ZerodhaOrderManager.EXCHANGE_ERROR_STATES
                ):
                    logging.error("Error thrown at exchange level!!!")
            else:
                if order_updated.order_type == OrderType.LIMIT and order_updated.category == OrderCategory.ENTRY_ORDER:
                    logging.info("LIMIT Order excution detected ... 1")
                    result = OrderExecutionState.LIMIT_ORDER 
                elif order_updated.order_type == OrderType.MARKET and order_updated.category == OrderCategory.ENTRY_ORDER:
                    logging.info("Direct MARKET Order excution detected ... 5")
                    result =  OrderExecutionState.MARKET_ORDER
                                         
                logging.warning(f"New order from Zerodha :  {order_updated.order_id}!!")

            if self.callback != None:
                self.callback(OrderResponse(self.user, order_updated, result))
            # PRODUCTION CODE

        except KiteException as e:
            error = str(e.code) + " " + e.args[0]
            logging.error(error)
            if self.callback != None:
                self.callback(OrderResponse(self.user, msg=error))

    def __modify_order(self, order: Order, omp: OrderModifyParams):
        logging.warning("Zerodha : Going to modify order with params %s", omp)
        try:
            order_id = self.kite_handle.modify_order(
                variety=self.kite_handle.VARIETY_REGULAR,
                order_id=order.order_id,
                quantity=omp.newQty,
                price=omp.newPrice,
                trigger_price=omp.newTriggerPrice,
                order_type=self.convertToBrokerOrderType(omp.newOrderType),
            )
            logging.info("Order modified successfully for order_id = %s", order_id)

            # # Modifiy the order params in Memory 
            # order.quantity = omp.newQty
            # order.price = omp.newPrice
            # order.trigger_price = omp.newTriggerPrice
            # order.order_type = omp.newOrderType

            if self.callback != None:                
                self.callback(OrderResponse(self.user, order))
        except Exception as e:
            logging.info("Order modify failed: %s", str(e))
            if self.callback != None:
                self.callback(OrderResponse(self.user, msg=str(e)))
            # raise Exception(str(e))

    def __cancel_order(self, order: Order):
        logging.info("Going to cancel order %s", order.order_id)
        try:
            order_id = self.kite_handle.cancel_order(
                variety=self.kite_handle.VARIETY_REGULAR, order_id=order.order_id
            )

            logging.info(
                "Order cancelled successfully, order_id = %s", order_id
            )
            order.last_order_update_timestamp = Utils.getEpoch()
            
            if self.callback != None:
                self.callback(OrderResponse(self.user, order))
        except Exception as e:
            logging.info("Order cancel failed: %s", str(e))
            if self.callback != None:
                self.callback(OrderResponse(self.user, msg=str(e)))
                

    def convertToBrokerProductType(self, product_type):
        if product_type == ProductType.MIS:
            return self.kite_handle.PRODUCT_MIS
        elif product_type == ProductType.NRML:
            return self.kite_handle.PRODUCT_NRML
        elif product_type == ProductType.CNC:
            return self.kite_handle.PRODUCT_CNC
        return None

    def convertToBrokerOrderType(self, order_type):
        if order_type == OrderType.LIMIT:
            return self.kite_handle.ORDER_TYPE_LIMIT
        elif order_type == OrderType.MARKET:
            return self.kite_handle.ORDER_TYPE_MARKET
        elif order_type == OrderType.SL_MARKET:
            return self.kite_handle.ORDER_TYPE_SLM
        elif order_type == OrderType.SL_LIMIT:
            return self.kite_handle.ORDER_TYPE_SL
        return None

    def convertToBrokerDirection(self, direction):
        if direction == Direction.LONG:
            return self.kite_handle.TRANSACTION_TYPE_BUY
        elif direction == Direction.SHORT:
            return self.kite_handle.TRANSACTION_TYPE_SELL
        return None

    def check_for_updates_in_order_status(
        self, order_current: Order, order_previous: Order, state_change
    ):
        if order_previous.order_status != order_current.order_status:
            if state_change:
                # order_previous.order_status = order_current.order_status
                logging.warning(
                    str(order_current.order_id)
                    + " has changed to "
                    + order_current.order_status
                    + " from "
                    + order_previous.order_status
                )

        order_timestamp_str = str(order_current.order_timestamp)
        order_timestamp = datetime.datetime.strptime(
            order_timestamp_str, "%Y-%m-%d %H:%M:%S"
        )
        epoch_time = int(order_timestamp.timestamp())

        order_current.last_order_update_timestamp = epoch_time

        # if order_previous.last_order_update_timestamp != epoch_time:
        #     order_previous.last_order_update_timestamp = epoch_time

        # if order_previous.exhange_update_timestamp != order_current.exhange_update_timestamp:
        #     order_previous.exhange_update_timestamp = order_current.exhange_update_timestamp

        # if order_previous.exchange_timestamp != order_current.exchange_timestamp:
        #     order_previous.exchange_timestamp = order_current.exchange_timestamp

        if order_previous.transaction_type != order_current.transaction_type:
            logging.warning(
                str(order_current.order_id)
                + " has changed to "
                + str(order_current.transaction_type)
                + " from "
                + str(order_previous.transaction_type)
            )
            # order_previous.transaction_type = order_current.transaction_type

        if order_previous.order_type != order_current.order_type:
            logging.warning(
                str(order_current.order_id)
                + " has changed to "
                + str(order_current.order_type)
                + " from "
                + str(order_previous.order_type)
            )
            # order_previous.order_type = order_current.order_type

        if order_previous.quantity != order_current.quantity:
            logging.error(
                str(order_current.order_id)
                + " has changed the quantity from "
                + str(order_current.quantity)
                + "to "
                + str(order_previous.quantity)
            )
            # order_previous.quantity = order_current.quantity

        # if order_previous.disclosed_quantity != order_current.disclosed_quantity:
        #     order_previous.disclosed_quantity = order_current.disclosed_quantity

        if order_previous.price != order_current.price:
            logging.warning(
                str(order_current.order_id)
                + " has changed to the price "
                + str(order_current.price)
                + " from "
                + str(order_previous.price)
            )
            # order_previous.price = order_current.price

        if order_previous.trigger_price != order_current.trigger_price:
            logging.warning(
                str(order_current.order_id)
                + " has changed to the price "
                + str(order_current.trigger_price)
                + " from "
                + str(order_previous.trigger_price)
            )
            # order_previous.trigger_price = order_current.trigger_price

        if order_previous.filled_quantity != order_current.filled_quantity:
            logging.warning(
                str(order_current.order_id)
                + " has changed to the filled_quantity "
                + str(order_current.filled_quantity)
                + " from "
                + str(order_previous.filled_quantity)
            )
            # order_previous.filled_quantity = order_current.filled_quantity

        if order_previous.pending_quantity != order_current.pending_quantity:
            logging.warning(
                str(order_current.order_id)
                + " has changed to the pending_quantity "
                + str(order_current.pending_quantity)
                + " from "
                + str(order_previous.pending_quantity)
            )
            # order_previous.pending_quantity = order_current.pending_quantity

        # if order_previous.cancelled_quantity != order_current.cancelled_quantity:
        #     logging.warn(str(self.order_id) + ' has changed to the cancelled_quantity ' + str(order_current.cancelled_quantity) + ' from ' + str(order_previous.cancelled_quantity))
        #     order_previous.cancelled_quantity = order_current.cancelled_quantity

        return order_current


class ZerodhaOrderManager(BaseOrderManager):
    TERMINAL_STATES = {"COMPLETE", "CANCELLED", "REJECTED"}
    EXCHANGE_ERROR_STATES = {
        "VALIDATION PENDING",
        "OPEN PENDING",
        "MODIFY VALIDATION PENDING",
        "MODIFY PENDING",
        "CANCEL PENDING",
    }

    # TRADE_STATE_OPEN_WAITTIME = 5
    
    # this defines, the percentage gap between trigger price and the limit price for options.
    SL_L_RANGE_OPTIONS = 10
    # this defines, the percentage gap between trigger price and the limit price for futures.
    SL_L_RANGE_FUTURES = 5
    # this defines, the percentage gap between trigger price and the limit price for futures.
    SL_L_RANGE_OTHERS = 5
    
    # wait time for an order to be in TradeState.OPEN
    TRADE_STATE_OPEN_WAITTIME = 3
    POLL_INTERVAL = 0.5

    def __init__(self, user_session, handle):
        super().__init__("zerodha")
        self.kite = handle
        self.user = user_session

    def placeOrder(self, oip: OrderInputParams, response_callback):
        ZerodhaRequest(self.kite).placeOrderAsync(
            self.user,
            params=[
                oip,
            ],
            callback=response_callback,
        )  # Fire & Exit

    def modifyOrder(self, order: Order, omp: OrderModifyParams, response_callback):
        ZerodhaRequest(self.kite).modifyOrderAsync(
            self.user,
            params=[
                order,
                omp,
            ],
            callback=response_callback,
        )  # Fire & Exit

    def cancelOrder(self, order: Order, response_callback):
        ZerodhaRequest(self.kite).cancelOrderAsync(
            self.user,
            params=[
                order,
            ],
            callback=response_callback,
        )  # Fire & Exit

    def process_order_update(
        self, order_previous: Order, order_current: Order, response_callback
    ):
        ZerodhaRequest(self.kite).orderUpdateAsync(
            self.user,
            params=[
                order_previous,
                order_current,
            ],
            callback=response_callback,
        )  # Fire & Exit
        
        
    def get_ranges(self):
        return (ZerodhaOrderManager.SL_L_RANGE_OPTIONS, ZerodhaOrderManager.SL_L_RANGE_FUTURES, ZerodhaOrderManager.SL_L_RANGE_OTHERS)

    ############################ THESE NEED TO BE DISCSUSSED #############################################
    def modifyOrderToMarket(self, order: Order):
        logging.info("%s: Going to modify order with params %s", self.broker)
        try:
            order_id = self.kite.modify_order(
                variety=self.kite.VARIETY_REGULAR,
                order_id=order.order_id,
                order_type=self.kite.ORDER_TYPE_MARKET,
            )

            logging.info(
                "%s Order modified successfully to MARKET for order_id = %s",
                self.broker,
                order_id,
            )
            order.last_order_update_timestamp = Utils.getEpoch()
            return order
        except Exception as e:
            logging.info("%s Order modify to market failed: %s", self.broker, str(e))
            raise Exception(str(e))

    def fetchAndUpdateAllOrderDetails(self, orders):
        logging.info("%s Going to fetch order book", self.broker)
        orderBook = None
        try:
            orderBook = self.kite.orders()
        except Exception as e:
            logging.error("%s Failed to fetch order book", self.broker)
            return

        logging.info("%s Order book length = %d", self.broker, len(orderBook))
        numOrdersUpdated = 0
        for bOrder in orderBook:
            foundOrder: Order = None
            for order in orders:
                if order.order_id == bOrder["order_id"]:
                    foundOrder = order
                    break

            if foundOrder != None:
                logging.info("Found order for order_id %s", foundOrder.order_id)
                foundOrder.quantity = bOrder["quantity"]
                foundOrder.filled_quantity = bOrder["filled_quantity"]
                foundOrder.pending_quantity = bOrder["pending_quantity"]
                foundOrder.order_status = bOrder["status"]
                if (
                    foundOrder.order_status == OrderStatus.CANCELLED
                    and foundOrder.filled_quantity > 0
                ):
                    # Consider this case as completed in our system as we cancel the order with pending qty when strategy stop timestamp reaches
                    foundOrder.order_status = OrderStatus.COMPLETE
                foundOrder.price = bOrder["price"]
                foundOrder.trigger_price = bOrder["trigger_price"]
                foundOrder.average_price = bOrder["average_price"]
                logging.info("%s Updated order %s", self.broker, foundOrder)
                numOrdersUpdated += 1

        logging.info(
            "%s: %d orders updated with broker order details",
            self.broker,
            numOrdersUpdated,
        )

    def convertToBrokerProductType(self, product_type):
        if product_type == ProductType.MIS:
            return self.kite.PRODUCT_MIS
        elif product_type == ProductType.NRML:
            return self.kite.PRODUCT_NRML
        elif product_type == ProductType.CNC:
            return self.kite.PRODUCT_CNC
        return None

    def convertToBrokerOrderType(self, order_type):
        if order_type == OrderType.LIMIT:
            return self.kite.ORDER_TYPE_LIMIT
        elif order_type == OrderType.MARKET:
            return self.kite.ORDER_TYPE_MARKET
        elif order_type == OrderType.SL_MARKET:
            return self.kite.ORDER_TYPE_SLM
        elif order_type == OrderType.SL_LIMIT:
            return self.kite.ORDER_TYPE_SL
        return None

    def convertToBrokerDirection(self, direction):
        if direction == Direction.LONG:
            return self.kite.TRANSACTION_TYPE_BUY
        elif direction == Direction.SHORT:
            return self.kite.TRANSACTION_TYPE_SELL
        return None

    def get_last_order_state(self, order_id):
        try:
            order_history = self.user_broker_handle.order_history(order_id)
            last_state = order_history.pop()
            return last_state
        except Exception as e:
            logging.error("%s Failed to fetch order book", str(e))
            return None

    ############################ THESE NEED TO BE DISCSUSSED #############################################
