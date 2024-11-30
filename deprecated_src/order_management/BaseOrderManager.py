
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
