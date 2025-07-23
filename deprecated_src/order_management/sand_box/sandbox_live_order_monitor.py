import logging
import threading
import time

from qb_utilities.sandbox_broker.sandbox import SandBoxBroker


class SandBoxLiveOrderMonitor:
    __instance = None

    @staticmethod
    def get_instance():  # singleton class
        if SandBoxLiveOrderMonitor.__instance is None:
            SandBoxLiveOrderMonitor()
        return SandBoxLiveOrderMonitor.__instance

    def __init__(self):
        if SandBoxLiveOrderMonitor.__instance is not None:
            raise Exception("This class is a singleton!")
        else:
            SandBoxLiveOrderMonitor.__instance = self
        self.on_order_update_listener = None
        self.sbb = None

    def init_sandbox_connection(self, order_listener):

        self.sbb = SandBoxBroker()
        self.on_order_update_listener = order_listener
        self.sbb.on_order_update = self.on_order_update
        t = threading.Thread(target=self.generate_random_order_update_signal)
        t.start()
        # self.sbb.connect()

    def on_order_update(self, data):
        self.on_order_update_listener(data)
        logging.warn(data)

    def generate_random_order_update_signal(self):
        while True:
            self.on_order_update("dummy data from sandbox broker")
            time.sleep(1)
