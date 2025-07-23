import asyncio
import os
import threading
import time
import psutil
from asyncio import Queue
from settings import *
import json

from qb_utilities.users.user import User
from event_processor import EventProcessor, TickerProcessor
from user_management.user_session import UserSession

# from state_machine import OrderStateMonitor
from ws_postback import socket_postback
from order_state_monitor import OrderStateMonitor
from mq_receiver import MQReceiver

from qb_utilities.orders.order import Order  # TEMP

from qb_utilities.logger import logging, log

log.init_logger("trade_manager")


class Algo:
    def __init__(self):
        pass

    def initialize(self):
        self.event_feeder_queue = Queue()
        self.order_handler_queue = Queue(10)
        self.db_saver_queue = Queue()
        self.event_processor = EventProcessor()
        # Hari-Review: It is subscribing to only one topic, there is no limit for topic subscription
        self.ticker_processor = MQReceiver(
            TOPIC_OPTION_CHAIN, asyncio.get_running_loop()
        )
        self.user_manager = {}
        self.alive = False
        self.running_loop = asyncio.get_running_loop()

        # Fetch all user details from DB
        self.users = User.get_user_list()

        # feature_id:1: On new user login in web_app, either by admin/super admin, a new user session has to be created.
        for user in self.users:
            self.user_manager[user.client_id] = UserSession(user, self.event_processor)

        self.order_state_monitor = OrderStateMonitor(
            self.order_handler_queue,
            self.ticker_processor.get_queue(),
            self.db_saver_queue,
            self.user_manager,
            asyncio.get_running_loop(),
            self.event_feeder,
        )

        # SIMULATION CODE
        self.status_max = 2
        self.order_max = 5
        self.status_counter = 0
        self.order_counter = 0
        self.order_list_counter = 0
        # self.dummy_orders = [{"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "OPEN", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 12:00:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"},
        #                     {"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "UPDATE", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 03:04:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"},
        #                     {"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "COMPLETE", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 11:29:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"}]

        self.dummy_update = [
            {
                "strategy_id": "4",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701018",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "OPEN",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "4",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701234",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "OPEN",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701019",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "OPEN",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701235",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "OPEN",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "4",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701018",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "UPDATE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "4",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701234",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "UPDATE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701019",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "UPDATE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701235",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "UPDATE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "4",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701018",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "COMPLETE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "4",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701234",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "COMPLETE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "RH1313",
                "account_id": "RH1313",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "RH1313",
                "order_id": "241106200701019",
                "exchange_order_id": "1200000060784321",
                "parent_order_id": "NULL",
                "status": "COMPLETE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
            {
                "strategy_id": "3",
                "user_id": "ZH1892",
                "account_id": "ZH1892",
                "unfilled_quantity": 0,
                "checksum": "",
                "placed_by": "ZH1892",
                "order_id": "241106200701235",
                "exchange_order_id": "1200000060784322",
                "parent_order_id": "NULL",
                "status": "COMPLETE",
                "status_message": "NULL",
                "status_message_raw": "NULL",
                "order_timestamp": "2024-11-06 10:15:46",
                "exchange_update_timestamp": "2024-11-06 10:15:46",
                "exchange_timestamp": "2024-11-06 10:15:46",
                "variety": "regular",
                "exchange": "NFO",
                "tradingsymbol": "NIFTY24N0724500CE",
                "instrument_token": 10000001,
                "order_type": "LIMIT",
                "transaction_type": "BUY",
                "validity": "DAY",
                "product": "NRML",
                "quantity": 25,
                "disclosed_quantity": 0,
                "price": 1,
                "trigger_price": 0,
                "average_price": 0,
                "filled_quantity": 0,
                "pending_quantity": 25,
                "cancelled_quantity": 0,
                "market_protection": 0,
                "meta": {},
                "tag": "NULL",
                "guid": "106206X8czub2p16oER",
            },
        ]

        self.dummy_orders = []
        for record in self.dummy_update:
            order = Order()
            order.is_live = True
            order.load_from_dict(record)
            order.price = float(order.price) if order.price else 0
            self.dummy_orders.append(order)

        # SIMULATION CODE

    async def run(self, is_simulate=False):
        self.alive = True

        print("01: Current active thread count: ", threading.active_count())
        # STEP 01 - RUN ORDER EVENTS PROCESSOR
        self.event_processor.start()

        # # STEP 02 - RUN TICKER DATA PROCESSOR
        self.ticker_processor.start()

        print("02: Current active thread count: ", threading.active_count())
        # STEP 04 - RUN ALL THE TRADE MANAGER
        for user_session in self.user_manager.values():
            tm = user_session.getTradeManager()
            tm.set_order_state_monitor(self.order_state_monitor)
            tm.set_event_feeder(self.event_feeder)
            tm.start()

        print("05: Current active thread count: ", threading.active_count())
        # STEP 05 - RUN APP MAIN THREAD TO KEEP THE SYSTEM AWAKE
        while self.alive:
            # print('05: Number of active sub-processes : ', childCount())
            if self.status_counter >= self.status_max:
                self.status_counter = 0
                user_connection_status = [
                    {user[0]: user[1].getBrokerSession()}
                    for user in self.user_manager.items()
                ]
                # await self.event_feeder.put(OMS2UIFeed({'OMS_STATUS': 'ALIVE', 'BROKER_STATUS': user_connection_status}))
                self.event_feeder(
                    {
                        "STATUS": {
                            "OMS_STATUS": "ALIVE",
                            "BROKER_STATUS": user_connection_status,
                        }
                    }
                )
            self.status_counter += 1

            # SIMULATION CODE
            if is_simulate:
                log.logger.warn("OMS Simulation packet sent")
                if self.order_counter >= self.order_max:
                    # await self.orderPostbackHandler(None) # TESTING
                    self.order_counter = 0
                    self.event_feeder(
                        {
                            "ORDER": self.dummy_orders[
                                self.order_list_counter
                            ].serialize()
                        }
                    )
                    # self.event_feeder(self.dummy_update[self.order_list_counter])
                    # await self.orderPostbackHandler(self.dummy_update[self.order_list_counter])
                    if self.order_list_counter >= 11:
                        self.order_list_counter = 0
                    else:
                        self.order_list_counter += 1
                self.order_counter += 1
            # SIMULATION CODE
            # log.logger.warn("OMS wake!")
            await asyncio.sleep(3)  # 10 secs
        log.logger.warn("OMS Stopped!")

    async def run_postback(self):
        await socket_postback(self.user_manager, self.orderPostbackHandler)

    async def stop(self):
        self.alive = False
        self.event_processor.stop()
        self.ticker_processor.stop()
        self.order_state_monitor.stop()
        for user_session in self.user_manager.values():
            user_session.getTradeManager().stop()

        while True:
            print("OMS stopping - active thread count: ", threading.active_count())
            await asyncio.sleep(1)
            if threading.active_count() < 5:
                break
        # await self.event_feeder.put(OMS2UIFeed({"oms_status": "stopped"}))
        self.event_feeder({"oms_status": "stopped"})
        log.logger.warn("Algo app is closed!")

    async def orderPostbackHandler(self, data, webhook_based=False):
        # data = {'account_id': 'ZH1892', 'unfilled_quantity': 0, 'checksum': '', 'placed_by': 'ZH1892', 'order_id': '241219201938776', 'exchange_order_id': '1400000203353551', 'parent_order_id': None, 'status': 'OPEN', 'status_message': None, 'status_message_raw': None, 'order_timestamp': '2024-12-19 15:24:39', 'exchange_update_timestamp': '2024-12-19 15:24:39', 'exchange_timestamp': '2024-12-19 15:24:39', 'variety': 'regular', 'exchange': 'NFO', 'tradingsymbol': 'NIFTY24D1923900CE', 'instrument_token': 12127746, 'order_type': 'LIMIT', 'transaction_type': 'BUY', 'validity': 'DAY', 'product': 'MIS', 'quantity': 25, 'disclosed_quantity': 0, 'price': 50, 'trigger_price': 0, 'average_price': 0, 'filled_quantity': 0, 'pending_quantity': 25, 'cancelled_quantity': 0, 'market_protection': 0, 'meta': {}, 'tag': 'quantum-blox', 'tags': ['quantum-blox'], 'guid': '106206XEq7ulVWdwXfr'}

        if webhook_based:
            uname = data["user_id"]
        else:
            uname = data["account_id"]
        if uname in self.user_manager:
            user_session = self.user_manager[uname]
            user_session.getTradeManager().on_order_state_update(data)
            # self.event_feeder(data)
            return True
        else:
            logging.warn("user {0} not found!".format(uname))
            return False
        
    async def userPostHandler(self, data): # from UI only cancel is implemented now other implementation need to be added later
        uname = data["user_id"]
        if uname in self.user_manager:
            user_session = self.user_manager[uname]
            user_session.getTradeManager().user_cancel_order(data)
            return True
        else:
            logging.warn("user {0} not found!".format(uname))
            return False

    def event_feeder(self, data):
        if self.running_loop.is_running():
            self.running_loop.create_task(self.event_feeder_queue.put(OMS2UIFeed(data)))
