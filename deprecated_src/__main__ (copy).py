# some_file.py
import os
import threading
import time

from UserTradeManager import UserTradeManager

from qb_utilities.logger import logging, log
import asyncio

log.init_logger('trade_manager')


logging.warn(f'Parent id = {os.getpid()}')
# ToDo Sankar: Need to change when we go for production with multiple user

# from TradeManagerMod import TradeManager
# zerodha_strategies = ['SAMPLE-TSS', 'NIFTY-TSS', 'BANKNIFTY-TSS']

# def do_this(user):
   
#   while True:  
#     print("Task done!" + str(user_id))
#     time.sleep(2)

# for id in range(5):
#     user_id = 1001 + id
#     tm_zerodha = threading.Thread(target=do_this(user_id)) #TradeManager.run('zerodha', user_id, zerodha_strategies))
#     tm_zerodha.start()

utm = UserTradeManager(1001)
utm.start()


async def do_io():
    while True:
        print('UTM Running')
        await asyncio.sleep(5)

# def handle_message(data):
#     json_data = json.load(data)
#     if json_data['action'] == 'new_user':
#         pass

# subscribe('USER_TRADE_MANAGER', handle_message)

loop = asyncio.get_event_loop()
loop.run_until_complete(do_io())
loop.close()
