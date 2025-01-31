from qb_utilities.orders.order import Order


class BaseOrderManager:
  def __init__(self, broker):
    self.broker = broker
    #TODO: How to properly get kite handle?

  def placeOrder(self, orderInputParams):
    pass

  def modifyOrder(self, order, orderModifyParams):
    pass

  def modifyOrderToMarket(self, order):
    pass

  def cancelOrder(self, order):
    pass

  def fetchAndUpdateAllOrderDetails(self, orders):
    pass

  def convertToBrokerProductType(self, product_type):
    return product_type

  def convertToBrokerOrderType(self, order_type):
    return order_type

  def convertToBrokerDirection(self, direction):
    return direction
  
  def get_ranges(self):
    pass
  
class OrderResponse:
    def __init__(self, user, order=None, result=0, msg=''):
      self.user = user
      self.order = order
      self.result = result   
      self.message = msg
      self.success = True if order!=None else False
      
class OrderExecutionState:
    COMPLETED_ORDER = 'COMPLETED_ORDER'
    PARTIALLY_FILLED = 'PARTIALLY_FILLED'
    UPDATE_TO_MARKET = "UPDATE_TO_MARKET"
    UPDATE_TO_LIMIT = "UPDATE_TO_LIMIT"
    LIMIT_ORDER = 'LIMIT_ORDER'
    MARKET_ORDER = 'MARKET_ORDER'
    DO_NOTHING = 'DO_NOTHING'   
    
  
# class OrderResponse:
#     def __init__(self, success=False, order=None):
#       self.success = success
#       self.order = order
  
