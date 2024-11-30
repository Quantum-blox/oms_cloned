# some_file.py
import os
import threading

from UserTradeManager import UserTradeManager

from qb_utilities.logger import logging, log
import asyncio

log.init_logger('trade_manager')

import subprocess 
import psutil
import time

def childCount():
    current_process = psutil.Process()
    children = current_process.children()
    return (len(children))

# logging.warn(f'Parent id = {os.getpid()}')
# ToDo Sankar: Need to change when we go for production with multiple user

NUM_USERS = 1
trade_managers = [UserTradeManager(u_user) for u_user in range(NUM_USERS)]

for tm in trade_managers:
    tm.start()

async def do_io():
    while True:
        print('Number of active threads : ', threading.active_count())
        print('Number of active sub-processes : ', childCount())
        print('App Awake!')
        await asyncio.sleep(5)

# def handle_message(data):
#     json_data = json.load(data)
#     if json_data['action'] == 'new_user':
#         pass

# subscribe('USER_TRADE_MANAGER', handle_message)

loop = asyncio.get_event_loop()
loop.run_until_complete(do_io())
loop.close()
