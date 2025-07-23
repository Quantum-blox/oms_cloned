import logging
from kiteconnect import KiteTicker


class ZerodhaLiveOrderMonitor:
    __instance = None

    @staticmethod
    def get_instance():  # singleton class
        if ZerodhaLiveOrderMonitor.__instance == None:
            ZerodhaLiveOrderMonitor()
        return ZerodhaLiveOrderMonitor.__instance

    def __init__(self):
        if ZerodhaLiveOrderMonitor.__instance != None:
            raise Exception("This class is a singleton!")
        else:
            ZerodhaLiveOrderMonitor.__instance = self
        self.on_order_update_listener = None
        self.kws = None
        pass

    def init_kite_connection(self, broker_app_details, order_listener):

        self.kws = KiteTicker(broker_app_details.api_key,
                              broker_app_details.access_token)
        print('Broker api_key:' + str(broker_app_details.api_key))
        print('Broker token:' + str(broker_app_details.access_token))
        self.on_order_update_listener = order_listener
        self.kws.on_connect = self.on_connect
        self.kws.on_order_update = self.on_order_update
        self.kws.connect(threaded=True)

    def on_connect(self, ws, response):
        print(ws.socket_url + '*************************************')
        logging.warn("On Connect")

    def on_order_update(self, ws, data):
        print(ws.socket_url + '*************************************')
        self.on_order_update_listener(data)
        logging.warn('returning')
