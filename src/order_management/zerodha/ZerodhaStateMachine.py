from enum import IntEnum, Enum
from qb_utilities.orders.order import Order
from qb_utilities.orders.order_status import OrderStatus
from BaseOrderManager import Transition
from order_state_monitor import OrderState


class ZerodhaOrderStatus:
    CREATED = "CREATED"
    OPEN = "OPEN"
    COMPLETE = "COMPLETE"
    OPEN_PENDING = "OPEN PENDING"
    VALIDATION_PENDING = "VALIDATION PENDING"
    PUT_ORDER_REQ_RECEIVED = "PUT ORDER REQ RECEIVED"
    TRIGGER_PENDING = "TRIGGER PENDING"
    REJECTED = "REJECTED"
    CANCELLED = "CANCELLED"
    UPDATE = "UPDATE"


def _num(x):
    return int(x or 0)


def _flt(x):
    return float(x or 0.0)


def _changed(a, b):
    return a != b


def _is_partial_fill(prev: Order, raw_data) -> bool:

    q0, f0 = _num(prev.quantity), _num(prev.filled_quantity)
    q1, f1 = _num(raw_data.get("quantity")), _num(raw_data.get("filled_quantity"))
    if q1 <= 0:
        return False
    return (f1 > f0) and (f1 < q1)


def _is_full_fill(raw_data) -> bool:
    q1, f1 = _num(raw_data.get("quantity")), _num(raw_data.get("filled_quantity"))
    return q1 > 0 and f1 >= q1


def _is_param_edit(prev: Order, raw_data) -> bool:
    return any(
        [
            _changed(prev.price, raw_data.get("price")),
            _changed(prev.trigger_price, raw_data.get("trigger_price")),
            _changed(
                (prev.order_type or "").upper(),
                (raw_data.get("order_type") or "").upper(),
            ),
        ]
    )


def _is_trigger_to_open(prev: Transition, raw_data) -> bool:
    """Check if order transitioned from trigger pending to open state using ranks"""
    return (
        prev == Transition.TRIGGER_PENDING
        and raw_data.get("status") == ZerodhaOrderStatus.OPEN
    )


def apply_transition(old_state: OrderState, raw_data):

    cause = raw_data.get("status")

    if cause == ZerodhaOrderStatus.UPDATE:
        if _is_full_fill(raw_data):
            transition = Transition.COMPLETE
        elif _is_partial_fill(old_state.order, raw_data):
            transition = Transition.PARTIALLY_FILLED
        elif _is_param_edit(old_state.order, raw_data):
            transition = Transition.EDITED
        else:
            transition = Transition.STATE_REFRESH

    elif cause == ZerodhaOrderStatus.TRIGGER_PENDING:
        transition = Transition.TRIGGER_PENDING

    elif cause == ZerodhaOrderStatus.OPEN:
        # From WS stream (not postback): treat OPEN echoes
        if _is_trigger_to_open(old_state.transition, raw_data):
            transition = Transition.TRIGGER_CLEARED
        elif _is_full_fill(raw_data):
            transition = Transition.COMPLETE
        elif _is_partial_fill(old_state.order, raw_data):
            transition = Transition.PARTIALLY_FILLED
        elif _is_param_edit(old_state.order, raw_data):
            transition = Transition.EDITED
        else:
            transition = Transition.OPEN

    elif cause == ZerodhaOrderStatus.COMPLETE:
        transition = Transition.COMPLETE

    elif cause == ZerodhaOrderStatus.CANCELLED:
        transition = Transition.CANCELLED

    elif cause == ZerodhaOrderStatus.REJECTED:
        transition = Transition.REJECTED

    else:
        # Any other echoes: monotonic, no regression
        transition = Transition.STATE_REFRESH

    return transition
