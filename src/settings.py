OMS_NS = '/oms'
STRATEGY_NS = '/strategy'
UI_NS = '/react'
KAFKA_NS = '/kafka'

SOCKET_IO_PATH = 'ws/qb-sockets'
UI2OMS_EVENT = 'ui2oms'
OMS2UI_EVENT = 'oms2ui'
STRATEGY2UI_EVENT = 'strategy2ui'
UI2STRATEGY_EVENT = 'ui2strategy'
KAFKA2UI_EVENT = 'kafka2ui'

UI_COMMAND = 'UI_COMMAND'
START_OMS = 'start_oms'
STOP_OMS = 'stop_oms'
START_STRATEGY = 'start_strategy'
STOP_STRATEGY = 'stop_strategy'
START_KAFKA = 'start_kafka'
STOP_KAFKA = 'stop_kafka'

QBSERVICE_PORT_CONFIG = 8888
PORT_CONFIG = 5555
IP_CONFIG = 'localhost'
SOCKET_IO_PATH = 'ws/qb-sockets'
SOCKET_SERVER_URL = f'http://{IP_CONFIG}:{QBSERVICE_PORT_CONFIG}'
ZERODHA_WEB_SOCKET = 'ws.kite.trade'

TOPIC_INDEX_DATA = 'ticks_index_spot_future_Socket'
# TOPIC_OPTION_CHAIN = 'ticks_nifty_optionChain_Socket'
TOPIC_OPTION_CHAIN = 'depth_nifty'

class UIFeed:
    def __init__(self, data, event=None, ns=UI_NS):
        self.event = event
        self.ns = ns
        self.data = data
        
class OMS2UIFeed(UIFeed):
    def __init__(self, data):
        super().__init__(data, OMS2UI_EVENT, OMS_NS)

class KAFKA2UIFeed(UIFeed):
    def __init__(self, data):
        super().__init__(data, KAFKA2UI_EVENT, KAFKA_NS)
        
class MLE2UIFeed(UIFeed):
    def __init__(self, data):
        super().__init__(data, STRATEGY2UI_EVENT, STRATEGY_NS)