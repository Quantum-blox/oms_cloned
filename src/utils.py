from qb_utilities.constants.Msg import Msg

class OrderStateUpdateMessage:
    def __init__(self, data):
        self.msg_type = Msg.BROKER_ORDER_UPDATE
        self.data = data


def noop_event_feeder(message):
    pass