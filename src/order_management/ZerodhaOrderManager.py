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
       
       #SHOULD BE MOVED OUT LATER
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
                
    def __place_order(self, oip: OrderInputParams):
        logging.warning('ZERODHA : Going to place order with params %s', oip)        
    
        # DEBUG CODE
        # time.sleep(5)
        # import uuid
        # order = Order(oip)
        # order.order_id = str(uuid.uuid4())
        # order.order_place_timestamp = Utils.getEpoch()
        # order.last_order_update_timestamp = Utils.getEpoch()     
        # order.order_status = OrderStatus.CREATED
        # order.category = OrderCategory.ENTRY_ORDER if order.is_entry_order else OrderCategory.SL_ORDER
        # # order.save()                   
        # if self.callback != None:                 
        #     self.callback(OrderResponse(self.user, order))
        # DEBUG CODE

        # PRODUCTION CODE
        logging.info(f'#### {self.kite_handle} ####')
        try:
            order_id = self.kite_handle.place_order(
                variety=self.kite_handle.VARIETY_REGULAR,
                exchange=self.kite_handle.EXCHANGE_NFO, # if oip.isFnO == True else self.kite_handle.EXCHANGE_NSE,
                tradingsymbol=oip.tradingsymbol,
                transaction_type=self.convertToBrokerDirection(
                    oip.direction),
                quantity=oip.qty,
                price=oip.price,
                trigger_price=oip.trigger_price,
                product=self.kite_handle.PRODUCT_MIS,
                order_type=self.convertToBrokerOrderType(oip.order_type),
                tag='quantum-blox'
            )
            logging.warning(f'Order placed successfully, order_id = {order_id}')
            order = Order(oip)
            order.order_id = order_id
            order.order_place_timestamp = Utils.getEpoch()
            order.last_order_update_timestamp = Utils.getEpoch()
            order.order_status = OrderStatus.OPEN
            order.category = OrderCategory.ENTRY_ORDER if order.is_entry_order else OrderCategory.SL_ORDER
            ################### BALA - THIS CAN BE SEPARATED TO IMPROVE PERFORMANCE ###################
            order.save()
            ################### BALA - THIS CAN BE SEPARATED TO IMPROVE PERFORMANCE ###################

            if self.callback != None:                 
                self.callback(OrderResponse(self.user, order))

        except KiteException as e:
            logging.error(str(e.code) + " " + e.args[0])
            if self.callback != None:                 
                self.callback(OrderResponse(self.user, None))
            # raise KiteException(e)
        
        # PRODUCTION CODE
                
    def __order_update(self, order_update, orders_history, user_id):
        result = 0        
        logging.warning('Going to UPDATE order with params')  
        
        ocr_id = order_update.get('order_id') 
        if orders_history.__contains__(ocr_id) != None:
            osp = orders_history[ocr_id]
            osp_state = osp['status']
        else:
            return        
            
        ocr = Order.fill(order_update)        
        ocr_state = ocr['status']
        
        #THIS NEEDS TO BE DISCUSSED WITH - HARI
        trade: Trade = TradeOrders.get_live_trade_object_from_orderid(ocr_id, user_id)        
       
        # if self.callback != None:                 
        #     self.callback(OrderResponse(self.user, order, result))    
    
        if trade is not None:
            logging.info('Received status = ' + ocr_state + ' Previous status = ' + osp_state + " " + str(self.symboltoCMPMap[self.trading_symbol]))

            if osp_state in ZerodhaOrderManager.TERMINAL_STATES:
                # do nothing
                logging.info('order state received out of sync for an already ' + osp_state + ' state.')
                result = OrderExecutionState.COMPLETED_ORDER

            elif ocr_state == OrderStatus.TRIGGER_PENDING:
                if osp_state == ocr_state:
                    # The current and previous state can be TRIGGER_PENDING when the orders are partially filled.
                    logging.info('New update to the order ' + str(ocr_id))
                self.check_for_updates_in_order_status(ocr, osp, True)
                result = OrderExecutionState.PARTIALLY_FILLED

            elif ocr_state == OrderStatus.OPEN:

                if osp_state == OrderStatus.TRIGGER_PENDING or osp_state == OrderStatus.CREATED:
                    # If current status is OPEN and previous status is TRIGGER_PENDING it denotes that a trigger price
                    # is hit and the market is changing to the state OPEN. While changing to OPEN it also converts the
                    # SL_LIMIT order type to LIMIT.

                    self.check_for_updates_in_order_status(ocr, osp,  True)
                    result = OrderExecutionState.UPDATE_OFFLINE_ORDER

                elif osp_state == OrderStatus.OPEN:
                    
                    # This routine is written with an expectation that when an order in TRIGGER PENDING state is 
                    # changed to OPEN state, and is not filled even after 
                    # ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME a new limit price is given for the order. 
                    # At that time status is changed to OPEN. Again if that new limit price is not filled for 
                    # above said wait time the below routine should execute it in MARKET order.                    

                    self.check_for_updates_in_order_status(ocr, osp,  True)
                    result = OrderExecutionState.UPDATE_ONLINE_ORDER

            elif ocr_state ==  OrderStatus.UPDATE:
                if osp_state == OrderStatus.OPEN:
                    logging.info(str(self.order_id) + ' Changes in an open order')
                    self.check_for_updates_in_order_status(ocr, osp,  False)

                elif osp_state == OrderStatus.TRIGGER_PENDING:
                    logging.info(str(self.order_id) + ' Change in trigger price/change in order type')

            elif ocr_state in ZerodhaOrderManager.TERMINAL_STATES:
                logging.warn('Lifespan of ' + str(self.order_id) + ' is over with the state '+ str(ocr_state))
                logging.warn('Killing the thread')
                self.check_for_updates_in_order_status(ocr, osp,  True)
                orders_history[ocr_id] = ocr
                return OrderExecutionState.COMPLETED_ORDER

            # High risk errors, which should not happen often
            elif ocr_state in ZerodhaOrderManager.EXCHANGE_ERROR_STATES:
                logging.error('Error thrown at exchange level!!!')

            orders_history[ocr_id] = ocr
        else:
            logging.error(f'Error fetching order from db for {self.order_id}!!')
        
        if self.callback != None:                 
            self.callback(OrderResponse(self.user, ocr, result))

        # PRODUCTION CODE

    def __modify_order(self, order: Order, orderModifyParams: OrderModifyParams):
        logging.warning('Zerodha : Going to modify order with params %s', orderModifyParams)
        try:           
            
            order.last_order_update_timestamp = Utils.getEpoch()
            ################### BALA - THIS CAN BE SEPARATED TO IMPROVE PERFORMANCE ###################
            order.save()
            ################### BALA - THIS CAN BE SEPARATED TO IMPROVE PERFORMANCE ###################
            
            order_id = self.kite_handle.modify_order(
                variety=self.kite_handle.VARIETY_REGULAR,
                order_id=order.order_id,
                quantity=orderModifyParams.newQty if orderModifyParams.newQty > 0 else None,
                price=orderModifyParams.newPrice if orderModifyParams.newPrice > 0 else None,
                trigger_price=orderModifyParams.newTriggerPrice if orderModifyParams.newTriggerPrice > 0 else None,
                order_type=orderModifyParams.newOrderType if orderModifyParams.newOrderType != None else None
            )
            logging.info('%s Order modified successfully for order_id = %s', self.broker, order_id)
            
            if self.callback != None:                 
                self.callback(OrderResponse(self.user, order))
        except Exception as e:
            logging.info('%s Order modify failed: %s', self.broker, str(e))
            if self.callback != None:                 
                self.callback(OrderResponse(self.user))
            raise Exception(str(e))   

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
       
    def check_for_updates_in_order_status(self, order_current, order_previous, state_change):

        if order_previous.order_status != order_current.order_status:
            if state_change:
                logging.warn(str(self.order_id) + ' has changed to ' + order_current.order_status + ' from ' + order_previous.order_status)
                # order_previous.order_status = order_current.order_status

        # order_timestamp_str = str(order_current.order_timestamp)
        # order_timestamp = datetime.datetime.strptime(order_timestamp_str, '%Y-%m-%d %H:%M:%S')
        # epoch_time = int(order_timestamp.timestamp())

        # if order_previous.last_order_update_timestamp != epoch_time:
        #     order_previous.last_order_update_timestamp = epoch_time

        # if order_previous.exhange_update_timestamp != order_current.exhange_update_timestamp:
        #     order_previous.exhange_update_timestamp = order_current.exhange_update_timestamp

        # if order_previous.exchange_timestamp != order_current.exchange_timestamp:
        #     order_previous.exchange_timestamp = order_current.exchange_timestamp

        if order_previous.order_type != order_current.order_type:
            logging.warn(str(self.order_id) + ' has changed to ' + str(order_current.order_type) + ' from ' + str(order_previous.order_type))
            # order_previous.order_type = order_current.order_type

        if order_previous.quantity != order_current.quantity:
            logging.error(str(self.order_id) + ' has changed the quantity from ' + str(order_current.quantity) + 'to ' + str(order_previous.quantity))
            # order_previous.quantity = order_current.quantity

        # if order_previous.disclosed_quantity != order_current.disclosed_quantity:
        #     order_previous.disclosed_quantity = order_current.disclosed_quantity

        if order_previous.price != order_current.price:
            logging.warn(str(self.order_id) + ' has changed to the price ' + str(order_current.price) + ' from ' + str(order_previous.price))
            # order_previous.price = order_current.price

        if order_previous.trigger_price != order_current.trigger_price:
            logging.warn(str(self.order_id) + ' has changed to the price ' + str(order_current.trigger_price) + ' from ' + str(order_previous.trigger_price))
            # order_previous.trigger_price = order_current.trigger_price

        if order_previous.filled_quantity != order_current.filled_quantity:
            logging.warn(str(self.order_id) + ' has changed to the filled_quantity ' + str(order_current.filled_quantity) + ' from ' + str(order_previous.filled_quantity))
            # order_previous.filled_quantity = order_current.filled_quantity

        if order_previous.pending_quantity != order_current.pending_quantity:
            logging.warn(str(self.order_id) + ' has changed to the pending_quantity ' + str(order_current.pending_quantity) + ' from ' + str(order_previous.pending_quantity))
            # order_previous.pending_quantity = order_current.pending_quantity

        # if order_previous.cancelled_quantity != order_current.cancelled_quantity:
        #     logging.warn(str(self.order_id) + ' has changed to the cancelled_quantity ' + str(order_current.cancelled_quantity) + ' from ' + str(order_previous.cancelled_quantity))
        #     order_previous.cancelled_quantity = order_current.cancelled_quantity

        # order_previous.save()
     
class ZerodhaOrderManager(BaseOrderManager):
    TERMINAL_STATES = {'COMPLETE', 'CANCELLED', 'REJECTED'}
    EXCHANGE_ERROR_STATES = {'VALIDATION PENDING', 'OPEN PENDING',
                             'MODIFY VALIDATION PENDING', 'MODIFY PENDING', 'CANCEL PENDING'}

    TRADE_STATE_OPEN_WAITTIME = 5

    def __init__(self, user_session, handle):
        super().__init__("zerodha")
        self.kite = handle
        self.user = user_session
        
    def placeOrder(self, oip: OrderInputParams, response_callback):
        ZerodhaRequest(self.kite).placeOrderAsync(self.user, params=[oip,], callback=response_callback)  # Fire & Exit        

    def modifyOrder(self, order: Order, orderModifyParams: OrderModifyParams, response_callback):
        ZerodhaRequest(self.kite).modifyOrderAsync(self.user, params=[
            order, orderModifyParams,], callback=response_callback)  # Fire & Exit
        
    def process_order_update(self, order_update, orders_history, user_id, response_callback): 
        ZerodhaRequest(self.kite).orderUpdateAsync(self.user, params=[
            order_update, orders_history, user_id,], callback=response_callback)  # Fire & Exit

    ############################ THESE NEED TO BE DISCSUSSED #############################################
    def modifyOrderToMarket(self, order: Order):
        logging.info('%s: Going to modify order with params %s', self.broker)
        try:
            order_id = self.kite.modify_order(
                variety=self.kite.VARIETY_REGULAR,
                order_id=order.order_id,
                order_type=self.kite.ORDER_TYPE_MARKET)

            logging.info(
                '%s Order modified successfully to MARKET for order_id = %s', self.broker, order_id)
            order.last_order_update_timestamp = Utils.getEpoch()
            return order
        except Exception as e:
            logging.info('%s Order modify to market failed: %s',
                         self.broker, str(e))
            raise Exception(str(e))

    def cancelOrder(self, order: Order):
        logging.info('%s Going to cancel order %s',
                     self.broker, order.order_id)
        try:
            order_id = self.kite.cancel_order(
                variety=self.kite.VARIETY_REGULAR,
                order_id=order.order_id)

            logging.info(
                '%s Order cancelled successfully, order_id = %s', self.broker, order_id)
            order.last_order_update_timestamp = Utils.getEpoch()
            return order
        except Exception as e:
            logging.info('%s Order cancel failed: %s', self.broker, str(e))
            raise Exception(str(e))

    def fetchAndUpdateAllOrderDetails(self, orders):
        logging.info('%s Going to fetch order book', self.broker)
        orderBook = None
        try:
            orderBook = self.kite.orders()
        except Exception as e:
            logging.error('%s Failed to fetch order book', self.broker)
            return

        logging.info('%s Order book length = %d', self.broker, len(orderBook))
        numOrdersUpdated = 0
        for bOrder in orderBook:
            foundOrder: Order = None
            for order in orders:
                if order.order_id == bOrder['order_id']:
                    foundOrder = order
                    break

            if foundOrder != None:
                logging.info('Found order for order_id %s',
                             foundOrder.order_id)
                foundOrder.quantity = bOrder['quantity']
                foundOrder.filled_quantity = bOrder['filled_quantity']
                foundOrder.pending_quantity = bOrder['pending_quantity']
                foundOrder.order_status = bOrder['status']
                if foundOrder.order_status == OrderStatus.CANCELLED and foundOrder.filled_quantity > 0:
                    # Consider this case as completed in our system as we cancel the order with pending qty when strategy stop timestamp reaches
                    foundOrder.order_status = OrderStatus.COMPLETE
                foundOrder.price = bOrder['price']
                foundOrder.trigger_price = bOrder['trigger_price']
                foundOrder.average_price = bOrder['average_price']
                logging.info('%s Updated order %s', self.broker, foundOrder)
                numOrdersUpdated += 1

        logging.info('%s: %d orders updated with broker order details',
                     self.broker, numOrdersUpdated)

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
            logging.error('%s Failed to fetch order book', str(e))
            return None


    ############################ THESE NEED TO BE DISCSUSSED #############################################
    
    
