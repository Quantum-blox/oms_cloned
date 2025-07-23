import logging
from qb_utilities.sandbox_broker.sandbox import SandBoxBroker
from ticker.BaseLiveOrderMonitor import BaseLiveOrderMonitor


class SandBoxLiveOrderMonitor(BaseLiveOrderMonitor):   
    __instance = None

    @staticmethod
    def get_instance(controller):  # singleton class
        if SandBoxLiveOrderMonitor.__instance == None:
            SandBoxLiveOrderMonitor.__instance = SandBoxLiveOrderMonitor(controller)
        return SandBoxLiveOrderMonitor.__instance
     
    def __init__(self, controller):
        super().__init__('sandbox', controller)
        self.instance_count = 0
        self.running = False   
       
    def start(self):
        if not self.running:
            logging.warn('Sandbox KiteTicker started') 
            self.ticker  = SandBoxBroker()
            self.ticker.on_connect = self.on_connect__
            self.ticker.on_order_update = self.on_order_update
            self.ticker.connect()
            self.running = True
        else:
           logging.warn('Sandbox already running') 
           
    def stop(self):        
        if (self.instance_count > 0):
            self.instance_count -= 1
            
        if (self.instance_count == 0):        
            self.running = False
            
        logging.warn('Sandbox live monitor stopped') 


    def on_order_update(self, ws, data):
        self.on_order_update__(data)
        logging.warn('on_order_update')
        
    def register_listener(self, listener):
        self.register_listener__(listener)
        
    def unregister_listener(self, listener):
        self.unregister_listener__(listener)
