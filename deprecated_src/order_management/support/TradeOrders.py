from qb_utilities.trade.trade import Trade
from qb_utilities.orders.order import Order

class TradeOrders:
       
    @staticmethod
    def get_trade_object_from_orderid(order_id, user_id) -> Trade:
        # need to get the trade id from order and from trade
        trade = Trade.get_trade_object_from_orderid(order_id)
        trade.entry_order, trade.sl_order = Order.get_orders_by_trade_id(
            trade.trade_id, user_id)
        return trade
    
    @staticmethod
    def get_live_trade_object_from_orderid(order_id, user_id) -> Trade:
        # need to get the trade id from order and from trade
        trade = Trade.get_live_trade_object_from_orderid(order_id)
        if trade is not None:
            trade.entry_order, trade.sl_order = Order.get_live_orders_by_trade_id(
                trade.trade_id, user_id)
        return trade

    
    
        
