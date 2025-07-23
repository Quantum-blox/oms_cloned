from queue import Queue
import time
import threading
import socketio
import json
import asyncio
from settings import *

class UIClient():
        sio = socketio.AsyncClient()

        def __init__(self):
            pass
        async def setup(self):
            self.call_backs()
            await self.sio.connect(f'https://algoapp.visenai.io', socketio_path=SOCKET_IO_PATH, namespaces=UI_NS) #/{IP_CONFIG}:{QBSERVICE_PORT_CONFIG}

        async def loop(self): 
            await self.sio.wait()
            
        def call_backs(self):
            @self.sio.on('connect', namespace=UI_NS)
            async def connect():               
                print('connection established to server')
                
            @self.sio.on(OMS2UI_EVENT, namespace=UI_NS)
            async def response1(data):
                print(f"Data Received from OMS-Server : {data}")     
                
            @self.sio.on(STRATEGY2UI_EVENT, namespace=UI_NS)
            async def response2(data):
                print(f"Data Received from STRATEGY-Server : {data}")   
                
            @self.sio.on(KAFKA2UI_EVENT, namespace=UI_NS)
            async def response3(data):
                print(f"Data Received from KAFKA-Server : {data}")  
                  
            @self.sio.on("*")
            async def response4(data):
                print(f"Data Received from ALL-Server : {data}")  

            # @self.sio.event
            @self.sio.on('disconnect', namespace=UI_NS)
            async def disconnect():
                print('disconnected from server')
                
        async def run(self):
            await self.setup()
            await self.loop()


async def main():
    oms_client = UIClient()
    await oms_client.run()

if __name__ == '__main__':
    asyncio.run(main())

