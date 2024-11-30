import json
import asyncio
import websockets
from settings import *
import logging

# THIS CODE NEED REFACTORING

async def connect_user(user_session, call_back):
    user_sess = user_session
    ws_url = f"wss://{ZERODHA_WEB_SOCKET}?api_key={user_session.api_key}&access_token={user_session.access_token}"

    try:
        async with websockets.connect(ws_url) as websocket:
            logging.info(f"Connected WebSocket for user {user_sess.getName()} with API key {user_session.api_key}")
            
            # Listen for messages
            async for message in websocket:
                if message == b'\x00':
                    user_sess.setBrokerSession(True)
                    continue            
                message = json.loads(message)  
                if message['type'] == 'order':          
                    data = message['data']
                    logging.info('Zerodha Socket response : %s',str(data))
                    await call_back(data)
    except:
        logging.error(f"Zerodha Web-Socket not connected for user : {user_sess.getName()}")


async def socket_postback(user_manager, call_back):
    tasks = [connect_user(user_session[1], call_back) for user_session in user_manager.items()]
    await asyncio.gather(*tasks)