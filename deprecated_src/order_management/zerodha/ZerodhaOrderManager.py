import datetime
import logging
import random

from kiteconnect.exceptions import KiteException
from ..BaseOrderManager import BaseOrderManager
from qb_utilities.constants.Direction import Direction
from qb_utilities.constants.OrderStatus import OrderStatus
from qb_utilities.constants.OrderType import OrderType
from qb_utilities.constants.ProductType import ProductType
from qb_utilities.orders.order import Order
from qb_utilities.orders.order_input_params import OrderInputParams
from qb_utilities.orders.order_modify_params import OrderModifyParams
from qb_utilities.utils.utils import Utils

from qb_utilities.trade.trade import Trade

from ..support.TradeOrders import TradeOrders


class ZerodhaOrderManager(BaseOrderManager):
    TERMINAL_STATES = {'COMPLETE', 'CANCELLED', 'REJECTED'}
    EXCHANGE_ERROR_STATES = {'VALIDATION PENDING', 'OPEN PENDING',
                             'MODIFY VALIDATION PENDING', 'MODIFY PENDING', 'CANCEL PENDING'}

    TRADE_STATE_OPEN_WAITTIME = 5

    def __init__(self, handle):
        super().__init__("zerodha")
        self.kite = handle

    def placeOrder(self, oip: OrderInputParams):
        logging.warning('%s: Going to place order with params %s',
                     self.broker, oip)
        
        #BALA-TESTING
        import uuid
        order = Order(oip)
        order.order_id = str(uuid.uuid4())
        order.order_place_timestamp = Utils.getEpoch()
        order.last_order_update_timestamp = Utils.getEpoch()
        return  order
        #BALA-TESTING

        try:
            order_id = self.kite.place_order(
                variety=self.kite.VARIETY_REGULAR,
                exchange=self.kite.EXCHANGE_NFO if oip.isFnO == True else self.kite.EXCHANGE_NSE,
                tradingsymbol=oip.tradingsymbol,
                transaction_type=self.convertToBrokerDirection(
                    oip.direction),
                quantity=oip.qty,
                price=oip.price,
                trigger_price=oip.trigger_price,
                product=self.convertToBrokerProductType(
                    oip.product_type),
                order_type=self.convertToBrokerOrderType(oip.order_type),
                tag='volquant'
            )

            logging.warn(
                '%s: Order placed successfully, order_id = %s', self.broker, order_id)
            order = Order(oip)
            order.order_id = order_id
            order.order_place_timestamp = Utils.getEpoch()
            order.last_order_update_timestamp = Utils.getEpoch()

            return order

        except KiteException as e:
            logging.error(str(e.code) + " " + e.args[0])
            raise KiteException(e)

    def modifyOrder(self, order: Order, orderModifyParams: OrderModifyParams):
        logging.warn('%s: Going to modify order with params %s',
                     self.broker, orderModifyParams)
        try:
            order_id = self.kite.modify_order(
                variety=self.kite.VARIETY_REGULAR,
                order_id=order.order_id,
                quantity=orderModifyParams.newQty if orderModifyParams.newQty > 0 else None,
                price=orderModifyParams.newPrice if orderModifyParams.newPrice > 0 else None,
                trigger_price=orderModifyParams.newTriggerPrice if orderModifyParams.newTriggerPrice > 0 else None,
                order_type=orderModifyParams.newOrderType if orderModifyParams.newOrderType != None else None
            )
            logging.info('%s Order modified successfully for order_id = %s', self.broker, order_id)
            return order
        except Exception as e:
            logging.info('%s Order modify failed: %s', self.broker, str(e))
            raise Exception(str(e))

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

    def process_order_update(self, order_update, osps, user_id):
        result = 0
        '''
        order_id = int(order_update.get('order_id'))
        osp = osps.setdefault(order_id, Order.get_live_order_by_id(order_id, user_id))
        logging.info(f'processing new order state for order {order_id}')
        curr_state = order_update['status']
        transaction_type = order_update['transaction_type']
        trade: Trade = TradeOrders.get_live_trade_object_from_orderid(order_id, user_id)
        if trade is not None:
            # ?
            logging.info('Received status = ' + curr_state + ' Previous status = ' +
                         osp.order_status + " " + str(self.symboltoCMPMap[self.trading_symbol]))

            if osp.order_status in ZerodhaOrderManager.TERMINAL_STATES:
                # do nothing
                logging.info('order state received out of sync for an already ' + osp.order_status + ' state.')
                result = 1

            elif curr_state == OrderStatus.TRIGGER_PENDING:
                if osp.order_status == curr_state:
                    # The current and previous state can be TRIGGER_PENDING when the orders are partially filled.
                    logging.info('New update to the order ' + str(self.order_id))
                self.check_for_updates_in_order_status(order_update, True)
                result = 2

            elif curr_state == OrderStatus.OPEN:

                if osp.order_status == OrderStatus.TRIGGER_PENDING or osp.order_status == OrderStatus.CREATED:
                    # If current status is OPEN and previous status is TRIGGER_PENDING it denotes that a trigger price
                    # is hit and the market is changing to the state OPEN. While changing to OPEN it also converts the
                    # SL_LIMIT order type to LIMIT.

                    self.check_for_updates_in_order_status(order_update, True)
                    result = 3

                elif osp.order_status == OrderStatus.OPEN:
                    
                    This routine is written with an expectation that when an order in TRIGGER PENDING state is 
                    changed to OPEN state, and is not filled even after 
                    ZerodhaOrderManager.TRADE_STATE_OPEN_WAITTIME a new limit price is given for the order. 
                    At that time status is changed to OPEN. Again if that new limit price is not filled for 
                    above said wait time the below routine should execute it in MARKET order.
                    

                    self.check_for_updates_in_order_status(order_update, True)
                    result = 4

            elif curr_state == 'UPDATE':
                if osp.order_status == OrderStatus.OPEN:
                    logging.info(str(self.order_id) + ' Changes in an open order')
                    self.check_for_updates_in_order_status(order_update, False)

                elif osp.order_status == OrderStatus.TRIGGER_PENDING:
                    logging.info(str(self.order_id) + ' Change in trigger price/change in order type')

            elif curr_state in ZerodhaOrderManager.TERMINAL_STATES:
                logging.warn('Lifespan of ' + str(self.order_id) + ' is over with the state '
                             + str(curr_state))
                logging.warn('Killing the thread')
                self.check_for_updates_in_order_status(order_update, True)
                osp.save()
                return 1

            # High risk errors, which should not happen often
            elif curr_state in ZerodhaOrderManager.EXCHANGE_ERROR_STATES:
                logging.error('Error thrown at exchange level!!!')

            osp.save()
        else:
            logging.error(f'Error fetching order from db for {self.order_id}!!')
        
        '''
        # return result, order_id
        return random.randint(1,4), 1001

    def get_last_order_state(self, order_id):
        try:
            order_history = self.user_broker_handle.order_history(order_id)
            last_state = order_history.pop()
            return last_state
        except Exception as e:
            logging.error('%s Failed to fetch order book', str(e))
            return None

    def check_for_updates_in_order_status(self, _current_order_data, state_change):

        if self.osp.order_status != _current_order_data.get('status'):
            if state_change:
                logging.warn(str(self.order_id) + ' has changed to ' +
                             _current_order_data.get('status') + ' from ' + self.osp.order_status)
                self.osp.order_status = _current_order_data.get('status')

        order_timestamp_str = str(_current_order_data.get('order_timestamp'))
        order_timestamp = datetime.datetime.strptime(order_timestamp_str, '%Y-%m-%d %H:%M:%S')
        epoch_time = int(order_timestamp.timestamp())

        if self.osp.last_order_update_timestamp != epoch_time:
            self.osp.last_order_update_timestamp = epoch_time

        # if self.osp.exhange_update_timestamp != _current_order_data.get('exchange_update_timestamp'):
        #     self.osp.exhange_update_timestamp = _current_order_data.get('exchange_update_timestamp')

        # if self.osp.exchange_timestamp != _current_order_data.get('exchange_timestamp'):
        #     self.osp.exchange_timestamp = _current_order_data.get(
        #         'exchange_timestamp')

        if self.osp.order_type != _current_order_data.get('order_type'):
            logging.warn(str(self.order_id) + ' has changed to ' + str(
                _current_order_data.get('order_type')) + ' from ' + str(self.osp.order_type))
            self.osp.order_type = _current_order_data.get('order_type')

        if self.osp.quantity != _current_order_data.get('quantity'):
            logging.error(str(self.order_id) + ' has changed the quantity from ' +
                          str(_current_order_data.get('quantity')) + 'to ' + str(self.osp.quantity))
            self.osp.quantity = _current_order_data.get('quantity')

        # if self.osp.disclosed_quantity != _current_order_data.get('disclosed_quantity'):
        #     self.osp.disclosed_quantity = _current_order_data.get(
        #         'disclosed_quantity')

        if self.osp.price != _current_order_data.get('price'):
            logging.warn(str(self.order_id) + ' has changed to the price ' +
                         str(_current_order_data.get('price')) + ' from ' + str(self.osp.price))
            self.osp.price = _current_order_data.get('price')

        if self.osp.trigger_price != _current_order_data.get('trigger_price'):
            logging.warn(str(self.order_id) + ' has changed to the price ' + str(
                _current_order_data.get('trigger_price')) + ' from ' + str(self.osp.trigger_price))
            self.osp.trigger_price = _current_order_data.get('trigger_price')

        if self.osp.filled_quantity != _current_order_data.get('filled_quantity'):
            logging.warn(str(self.order_id) + ' has changed to the filled_quantity ' + str(
                _current_order_data.get('filled_quantity')) + ' from ' + str(self.osp.filled_quantity))
            self.osp.filled_quantity = _current_order_data.get('filled_quantity')

        if self.osp.pending_quantity != _current_order_data.get('pending_quantity'):
            logging.warn(str(self.order_id) + ' has changed to the pending_quantity ' + str(
                _current_order_data.get('pending_quantity')) + ' from ' + str(self.osp.pending_quantity))
            self.osp.pending_quantity = _current_order_data.get('pending_quantity')

        # if self.osp.cancelled_quantity != _current_order_data.get('cancelled_quantity'):
        #     logging.warn(str(self.order_id) + ' has changed to the cancelled_quantity ' + str(
        #         _current_order_data.get('cancelled_quantity')) + ' from ' + str(self.osp.cancelled_quantity))
        #     self.osp.cancelled_quantity = _current_order_data.get('cancelled_quantity')

        self.osp.save()
