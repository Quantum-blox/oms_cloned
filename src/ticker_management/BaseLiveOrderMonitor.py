
class BaseLiveOrderMonitor: 
    def __init__(self, name, controller):
        self.broker_name = name        
        print('Broker : ******' + self.broker_name)
        self.broker = controller.getBrokerLogin()
        if self.broker == None:
            print('Broker None')
        
        self.broker_handle = self.broker.get_broker_handle()
        self.broker_app_details = self.broker.get_broker_app_details()
        print('Broker api_key:' + str(self.broker_app_details.api_key))
        print('Broker token:' + str(self.broker_app_details.access_token))
        
        self.ticker = None
        self.order_update_listener = []
        self.running = False        
    
    def get_broker_name(self):
        return self.broker_name    
    def start__(self):
        pass
    def stop__(self):
        pass
    def on_connect__(self, ws, response):        
        pass
    def on_order_update__(self, data):
        for listener in self.order_update_listener:
            listener(data)                
    def register_symbols(self, symbols):
        pass    
    
    def register_listener__(self, listener):
        self.order_update_listener.append(listener)        
    def unregister_listener__(self, listener):
        self.order_update_listener.remove(listener)
        
    
