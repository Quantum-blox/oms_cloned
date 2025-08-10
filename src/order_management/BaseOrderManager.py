from enum import Enum
from dataclasses import dataclass
from typing import Optional
from .zerodha.ZerodhaStateMachine import Transition


class BaseOrderManager:
    def __init__(self, broker):
        self.broker = broker
        # TODO: How to properly get kite handle?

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
    def __init__(self, user, order=None, order_state=None, result=0, msg=""):
        self.user = user
        self.order = order
        self.order_state = order_state
        self.result = result
        self.message = msg
        self.success = True if order != None else False


class OrderExecutionState:
    COMPLETED_ORDER = "COMPLETED_ORDER"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    UPDATE_TO_MARKET = "UPDATE_TO_MARKET"
    UPDATE_TO_LIMIT = "UPDATE_TO_LIMIT"
    LIMIT_ORDER = "LIMIT_ORDER"
    MARKET_ORDER = "MARKET_ORDER"
    DO_NOTHING = "DO_NOTHING"


@dataclass
class BrokerAgnosticState:
    order_id: str
    status: str
    transition: Transition
    quantity: int
    filled_quantity: int
    cancelled_quantity: int
    average_price: float
    price: Optional[float]
    trigger_price: Optional[float]
    order_type: Optional[str]
    is_terminal: bool
    # helpful hints for decisions (optional)
    fill_state: str  # "NOFILL" | "PARTIAL" | "FULL" | "UNKNOWN"
    sl_converted_to_limit: bool  # SL -> LIMIT conversion detected
    trigger_cleared: bool  # trigger_price became 0 with LIMIT


class Transition(str, Enum):
    CREATED = "CREATED"
    EDITED = "EDITED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    COMPLETE = "COMPLETE"
    TRIGGER_PENDING = "TRIGGER_PENDING"
    TRIGGER_CLEARED = "TRIGGER_CLEARED"
    OPEN = "OPEN"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    STATE_REFRESH = "STATE_REFRESH"
    PROGRESSED = "PROGRESSED"

    @classmethod
    def is_terminal(cls, transition: "Transition") -> bool:
        return transition in {cls.COMPLETE, cls.CANCELLED, cls.REJECTED}
