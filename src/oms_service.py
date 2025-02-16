import asyncio
import threading
from algo import Algo, OMS2UIFeed
import json

from random import random
from threading import Thread, Event
from time import sleep
import signal

import uvicorn
from fastapi import FastAPI
from starlette.requests import Request

import socketio
from settings import *
from argparse import ArgumentParser


class GUIHandler:
    def __init__(self, data_queue, sio):
        self.data_queue = data_queue
        self.sio = sio

    async def run(self):
        while True:         
            feed:UIFeed = await self.data_queue.get()
            if self.sio.connected:
                await self.sio.emit(feed.event, feed.data, feed.ns)    
                 
class Container:
    algo = Algo()

app = FastAPI()

class OMSClient():
        def __init__(self, algo):
            self.sio = socketio.AsyncClient()
            self.algo = algo
            
        async def setup(self):
            self.call_backs()
            try:
                await self.sio.connect(SOCKET_SERVER_URL, socketio_path=SOCKET_IO_PATH, namespaces=OMS_NS)
                await asyncio.sleep(2)
                self.gui_handler = GUIHandler(self.algo.event_feeder_queue, sio=self.sio)
                asyncio.create_task(self.gui_handler.run())
            except:
                print('Run QB-Service first')

        async def loop(self): 
            await self.sio.wait()            

        def call_backs(self):
            @self.sio.on('connect', namespace=OMS_NS)
            async def connect():  
                self.sio.connected = True         
                print('connection established to server')
                
            @self.sio.on(UI2OMS_EVENT, namespace=OMS_NS)
            async def response(data):
                print(f"Data Received from Server : {data}")
                await uiRequestHandler(data)       

            @self.sio.on('disconnect', namespace=OMS_NS)
            async def disconnect():
                self.sio.connected = False
                print('disconnected from server')
                
        async def run(self):
            await self.setup()            
            await self.loop()

@app.get("/")
def home(): 
    if Container.algo.alive:
        res = "Algo App is running"
    else:
        res = "Algo App is stopped"    
    return res

@app.post('/webhook', status_code=200)
async def webhook(request: Request):
    payload_text = await request.body()
    payload_json = json.loads(payload_text)
    
    if Container.algo.orderPostbackHandler(payload_json):
        return {"Order Update": "OK"} 
    else:
        return {"Order Update": "ERROR"}     

async def uiRequestHandler(payload):
    payload_json = json.loads(payload)
    await Container.algo.userPostHandler(payload_json)  

main_active = False       
async def main_thread():
    while main_active:
        print(f"OMS Service is ALIVE!")
        await asyncio.sleep(1)
        
async def stop_main_thread():
    main_active = False
    print(f"OMS Service is STOPPED!")

async def start_server():
    config = uvicorn.Config(app=app, host=IP_CONFIG, port=PORT_CONFIG, loop='asyncio') #log_level="info",
    config.access_log = False
    config.log_config = None
    config.log_level = None
    
    server = uvicorn.Server(config)
    await server.serve()

async def main(is_sim:bool):
    Container.algo.initialize()
    oms_client = OMSClient(Container.algo)
    await asyncio.gather(start_server(), main_thread(), oms_client.run(), Container.algo.run(is_simulate=is_sim), Container.algo.run_postback(), Container.algo.order_state_monitor.run())       
   
if __name__ == '__main__':    
    parser = ArgumentParser()
    parser.add_argument("-s", "--simulate",  action='store_true', help="enable/disable simulation order packets")
    args = parser.parse_args()
    
    simulate = False
    if args.simulate:
        simulate = True
        print("OMS - Simulation enabled")
    else:
        print("OMS - Simulation disabled")
    
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main(simulate))
    loop.run_until_complete(stop_main_thread())
    loop.close()   


