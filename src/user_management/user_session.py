from qb_utilities.qb_broker_login.zerodha.zerodha_login_user import QBZerodhaLoginUser
from ticker_management.ZerodhaLiveOrderMonitor import ZerodhaLiveOrderMonitor

from trade_manager import TradeManager
from order_management.ZerodhaOrderManager import ZerodhaOrderManager
from qb_utilities.users.user import User
from qb_utilities.constants.Brokers import Broker


class UserSession:
    def __init__(self, user:User, event_processor, order_state_monitor):
        
        self.name = user.client_id
        self.broker_config = user.broker      
        self.stratgies_config = user.strategies
        self.api_key = user.api_key
        self.access_token = user.access_token
        
        self.broker_connection = False
        self.ticker_monitor = None

        if self.broker_config.lower() == Broker.ZERODHA:
            # 1. Handle Init
            broker_handle = QBZerodhaLoginUser.get_handle(user)
            # 2. Order Manager Init
            self.order_manager = ZerodhaOrderManager(self, broker_handle)            
        else:
            # Other broker ordermanager code implemented here
            pass

        self.trade_manager = TradeManager(self, event_processor, self.order_manager, order_state_monitor)        

    def getStrategies(self):
        return self.stratgies_config

    def getId(self):
        return self.name

    def getName(self):
        return self.name

    def updateStragies(self):
        pass  # To Be implemented for dynamic updates of strategies

    def isSubscribed(self, strategy):
        return self.stratgies_config.__contains__(strategy)

    def getTradeManager(self):
        return self.trade_manager

    def getTickerMonitor(self):
        return self.ticker_monitor

    def getOrderManager(self):
        return self.order_manager
    
    def setBrokerSession(self, is_alive:bool): #Zerodha Sesssion
        self.broker_connection = is_alive
        
    def getBrokerSession(self): #Zerodha Sesssion
        return self.broker_connection    
    
    # def getBrokerLogin(self):
    #     return self.broker_login
