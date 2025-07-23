import logging
from kiteconnect import KiteTicker
# from UserConfig import UserConfig
from .BaseLiveOrderMonitor import BaseLiveOrderMonitor

class ZerodhaLiveOrderMonitor(BaseLiveOrderMonitor):
    __instance = None
    
    @staticmethod
    def get_instance(controller):  # singleton class
        if ZerodhaLiveOrderMonitor.__instance == None:
            ZerodhaLiveOrderMonitor.__instance = ZerodhaLiveOrderMonitor(controller)
        return ZerodhaLiveOrderMonitor.__instance
    
    def __init__(self, controller):
        super().__init__('zerodha', controller)
        self.instance_count = 0
        self.running = False                

    def start(self):
        if not self.running:
            logging.warn('Zerodha KiteTicker started') 
            self.ticker = KiteTicker(self.broker_app_details.api_key,
                                     self.broker_app_details.access_token)
            self.ticker.on_connect = self.on_connect__
            self.ticker.on_order_update = self.on_order_update
            self.ticker.connect(threaded=True)
            self.running = True
        else:
            self.instance_count += 1
            logging.warn('Zerodha already running') 
           
    def stop(self):        
        if (self.instance_count > 0):
            self.instance_count -= 1
            
        if (self.instance_count == 0):        
            self.running = False
        logging.warn('Zerodha live monitor stopped')         

    def on_order_update(self, ws, data):
        self.on_order_update__(data)
        logging.warn('on_order_update')
        
    def register_listener(self, listener):
        self.register_listener__(listener)
        
    def unregister_listener(self, listener):
        self.unregister_listener__(listener)