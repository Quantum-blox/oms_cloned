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
from state_machine import OrderStateMonitor
from ws_postback import socket_postback

from qb_utilities.logger import logging, log
log.init_logger('trade_manager')


class Algo:
    def __init__(self):   
        self.event_feeder_queue = Queue()
        self.event_processor = EventProcessor()
        self.ticker_processor = TickerProcessor()
        self.order_state_monitor = OrderStateMonitor()
        self.user_manager = {}        
        self.alive = False
        self.running_loop = None
        
        # Fetch all user details from DB        
        self.users = User.get_user_list()
        
        # feature_id:1: On new user login in web_app, either by admin/super admin, a new user session has to be created.
        for user in self.users:
            self.user_manager[user.client_id] = UserSession(user, self.event_processor, self.order_state_monitor)
                   
        #SIMULATION CODE
        self.status_max = 2
        self.order_max = 5
        self.status_counter = 0
        self.order_counter = 0
        self.order_list_counter = 0    
        self.dummy_orders = [{"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "OPEN", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 12:00:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"},
                            {"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "UPDATE", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 03:04:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"},
                            {"user_id": "RH1313", "unfilled_quantity": 0, "app_id": 104387, "checksum": "02d936883a55dd9aa06ae391fa462f3ad80e9f614c1993f677dd204b043b492b", "placed_by": "RH1313", "order_id": "241018201326689", "exchange_order_id": "1100000103559866", "parent_order_id": "NULL", "status": "COMPLETE", "status_message": "NULL", "status_message_raw": "NULL", "order_timestamp": "2024-10-18 11:29:25", "exchange_update_timestamp": "2024-10-18 12:00:25", "exchange_timestamp": "2024-10-18 12:00:25", "variety": "regular", "exchange": "NFO", "tradingsymbol": "NIFTY24O2425050CE", "instrument_token": 11268098, "order_type": "LIMIT", "transaction_type": "BUY", "validity": "DAY", "product": "MIS", "quantity": 25, "disclosed_quantity": 0, "price": 10, "trigger_price": 0, "average_price": 0, "filled_quantity": 0, "pending_quantity": 25, "cancelled_quantity": 0, "market_protection": 0, "meta": {}, "tag": "quantum-blox", "tags": ["quantum-blox"], "guid": "104387XVWqUZU8xRLAO"}]


        self.dummy_update = [
                            {'account_id': 'RH1313', 'strategy_data': {'strategy_name': 'NIFTY-TSS', 'msg_type': 'new_trade', 'trade': {'exchange': 'NSE', 'trade_id': '1637285f-945a-45e4-a979-ceed184cd20d', 'trade_type': '', 'tradingsymbol': 'NIFTY24D0524450PE', 'trading_token': '13573634', 'strategy_id': 2, 'direction': 'long', 'product_type': 'MIS', 'is_futures': False, 'is_options': False, 'option_type': None, 'is_place_market_order': False, 'intraday_squareoff_timestamp': None, 'reference_price': 113.3, 'entry': 140.5, 'requested_qty': 1.0, 'filled_qty': 0, 'entry_order_type': 'SL_LIMIT', 'name': '2_2_0', 'has_stoploss': False, 'has_target': False, 'is_stoploss_placed': False, 'is_target_placed': False, 'execution_type': None, 'stop_loss_pct': 0, 'initial_stop_loss': 115.25, 'stop_loss': 115.25, 'sl_order_type': 'SL_LIMIT', 'target': 0, 'cmp': 0, 'trade_state': 'created', 'timestamp': None, 'create_timestamp': 1733327439.741404, 'start_timestamp': 1733327439, 'end_timestamp': None, 'pnl': 0, 'pnl_percentage': 0, 'exit': None, 'exit_reason': None, 'entry_order': None, 'sl_order': None, 'target_order': None}}},
                            {'account_id': 'ZH1892', 'strategy_data': {'strategy_name': 'NIFTY-TSS', 'msg_type': 'new_trade', 'trade': {'exchange': 'NSE', 'trade_id': '1637285f-945a-45e4-a979-ceed184cd20d', 'trade_type': '', 'tradingsymbol': 'NIFTY24D0524450PE', 'trading_token': '13573634', 'strategy_id': 2, 'direction': 'long', 'product_type': 'MIS', 'is_futures': False, 'is_options': False, 'option_type': None, 'is_place_market_order': False, 'intraday_squareoff_timestamp': None, 'reference_price': 113.3, 'entry': 140.5, 'requested_qty': 1.0, 'filled_qty': 0, 'entry_order_type': 'SL_LIMIT', 'name': '2_2_0', 'has_stoploss': False, 'has_target': False, 'is_stoploss_placed': False, 'is_target_placed': False, 'execution_type': None, 'stop_loss_pct': 0, 'initial_stop_loss': 115.25, 'stop_loss': 115.25, 'sl_order_type': 'SL_LIMIT', 'target': 0, 'cmp': 0, 'trade_state': 'created', 'timestamp': None, 'create_timestamp': 1733327439.741404, 'start_timestamp': 1733327439, 'end_timestamp': None, 'pnl': 0, 'pnl_percentage': 0, 'exit': None, 'exit_reason': None, 'entry_order': None, 'sl_order': None, 'target_order': None}}},
                            
                            {'account_id': 'RH1313', 'strategy_data': {'strategy_name': 'NIFTYBUY-TSS', 'msg_type': 'new_trade', 'trade': {'exchange': 'NSE', 'trade_id': '74c4ed0a-1699-4ae6-a42a-3da695d44557', 'trade_type': '', 'tradingsymbol': 'NIFTY24D0524500CE', 'trading_token': '13573890', 'strategy_id': 3, 'direction': 'long', 'product_type': 'MIS', 'is_futures': False, 'is_options': False, 'option_type': None, 'is_place_market_order': False, 'intraday_squareoff_timestamp': None, 'reference_price': 105.15, 'entry': 131.45, 'requested_qty': 1.0, 'filled_qty': 0, 'entry_order_type': 'SL_LIMIT', 'name': '3_1_0', 'has_stoploss': False, 'has_target': False, 'is_stoploss_placed': False, 'is_target_placed': False, 'execution_type': None, 'stop_loss_pct': 0, 'initial_stop_loss': 107.8, 'stop_loss': 107.8, 'sl_order_type': 'SL_LIMIT', 'target': 0, 'cmp': 0, 'trade_state': 'created', 'timestamp': None, 'create_timestamp': 1733219293.059301, 'start_timestamp': 1733219293, 'end_timestamp': None, 'pnl': 0, 'pnl_percentage': 0, 'exit': None, 'exit_reason': None, 'entry_order': None, 'sl_order': None, 'target_order': None}}},        
                            {'account_id': 'ZH1892', 'strategy_data': {'strategy_name': 'NIFTYBUY-TSS', 'msg_type': 'new_trade', 'trade': {'exchange': 'NSE', 'trade_id': '74c4ed0a-1699-4ae6-a42a-3da695d44557', 'trade_type': '', 'tradingsymbol': 'NIFTY24D0524500CE', 'trading_token': '13573890', 'strategy_id': 3, 'direction': 'long', 'product_type': 'MIS', 'is_futures': False, 'is_options': False, 'option_type': None, 'is_place_market_order': False, 'intraday_squareoff_timestamp': None, 'reference_price': 105.15, 'entry': 131.45, 'requested_qty': 1.0, 'filled_qty': 0, 'entry_order_type': 'SL_LIMIT', 'name': '3_1_0', 'has_stoploss': False, 'has_target': False, 'is_stoploss_placed': False, 'is_target_placed': False, 'execution_type': None, 'stop_loss_pct': 0, 'initial_stop_loss': 107.8, 'stop_loss': 107.8, 'sl_order_type': 'SL_LIMIT', 'target': 0, 'cmp': 0, 'trade_state': 'created', 'timestamp': None, 'create_timestamp': 1733219293.059301, 'start_timestamp': 1733219293, 'end_timestamp': None, 'pnl': 0, 'pnl_percentage': 0, 'exit': None, 'exit_reason': None, 'entry_order': None, 'sl_order': None, 'target_order': None}}},        
            
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701018","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"OPEN","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701234","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"OPEN","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701019","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"OPEN","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701235","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"OPEN","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701018","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"UPDATE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701234","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"UPDATE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701019","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"UPDATE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701235","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"UPDATE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701018","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"COMPLETE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701234","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"COMPLETE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"RH1313","unfilled_quantity":0,"checksum":"","placed_by":"RH1313","order_id":"241106200701019","exchange_order_id":"1200000060784321","parent_order_id":"NULL","status":"COMPLETE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                            {"account_id":"ZH1892","unfilled_quantity":0,"checksum":"","placed_by":"ZH1892","order_id":"241106200701235","exchange_order_id":"1200000060784322","parent_order_id":"NULL","status":"COMPLETE","status_message":"NULL","status_message_raw":"NULL","order_timestamp":"2024-11-06 10:15:46","exchange_update_timestamp":"2024-11-06 10:15:46","exchange_timestamp":"2024-11-06 10:15:46","variety":"regular","exchange":"NFO","tradingsymbol":"NIFTY24N0724500CE","instrument_token":12901378,"order_type":"LIMIT","transaction_type":"BUY","validity":"DAY","product":"NRML","quantity":25,"disclosed_quantity":0,"price":1,"trigger_price":0,"average_price":0,"filled_quantity":0,"pending_quantity":25,"cancelled_quantity":0,"market_protection":0,"meta":{},"tag":"NULL","guid":"106206X8czub2p16oER"},
                        ]
        
       
        #SIMULATION CODE        


    async def run(self, is_simulate=False):
        self.alive = True        
        self.running_loop = asyncio.get_running_loop()        

        print("01: Current active thread count: ", threading.active_count())
        # STEP 01 - RUN ORDER EVENTS PROCESSOR
        self.event_processor.start()
        
        # STEP 02 - RUN TICKER DATA PROCESSOR
        self.ticker_processor.start()
        
         # STEP 03 - ORDER STATE MONITOR PROCESSOR
        self.order_state_monitor.start()

        print("02: Current active thread count: ", threading.active_count())
        # STEP 04 - RUN ALL THE TRADE MANAGER
        for user_session in self.user_manager.values():
            user_session.getTradeManager().set_event_feeder(self.event_feeder)
            user_session.getTradeManager().start()  
            
        print("05: Current active thread count: ", threading.active_count())        
        # STEP 05 - RUN APP MAIN THREAD TO KEEP THE SYSTEM AWAKE
        while self.alive:
            # print('05: Number of active sub-processes : ', childCount())  
            if self.status_counter >= self.status_max:
                self.status_counter = 0
                user_connection_status = [{user[0]:user[1].getBrokerSession()} for user in self.user_manager.items()]
                # await self.event_feeder.put(OMS2UIFeed({'OMS_STATUS': 'ALIVE', 'BROKER_STATUS': user_connection_status}))
                self.event_feeder({'OMS_STATUS': 'ALIVE', 'BROKER_STATUS': user_connection_status})
            self.status_counter += 1
            
            #SIMULATION CODE
            if is_simulate: 
                log.logger.warn("OMS Simulation packet sent")
                if self.order_counter >= self.order_max:
                    self.order_counter = 0
                    self.event_feeder(self.dummy_update[self.order_list_counter])
                    # await self.orderPostbackHandler(self.dummy_update[self.order_list_counter]) 
                    if self.order_list_counter >= 11:
                        self.order_list_counter = 0
                    else:
                        self.order_list_counter += 1
                self.order_counter += 1     
            #SIMULATION CODE
            log.logger.warn("OMS wake!")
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
        if webhook_based:
            uname = data['user_id']
        else:
            uname = data['account_id']
        if uname in self.user_manager:
            user_session = self.user_manager[uname]
            user_session.getTradeManager().on_order_state_update(data)
            self.event_feeder(data)
            return True
        else:
            logging.warn('user {0} not found!'.format(uname))
            return False
        
        
    def event_feeder(self, data):
        if self.running_loop.is_running():
            self.running_loop.create_task(self.event_feeder_queue.put(OMS2UIFeed(data)))