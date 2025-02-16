from qb_utilities.constants.Msg import Msg

class OrderStateUpdateMessage:
    def __init__(self, data):
        self.msg_type = Msg.BROKER_ORDER_UPDATE
        self.data = data
        

class CancelType:
    SINGLE = 'single'
    ALL = 'all'
    STRATEGY = 'strategy'
    USER = 'user'

class OrderCancelMessage:
    def __init__(self, data, cancel_type=CancelType.SINGLE):
        self.msg_type = Msg.CANCEL_ORDER
        self.data = data
        self.cancel_type = cancel_type


def noop_event_feeder(message):
    pass