import threading

class RepeatingTimer(threading.Thread):
    def __init__(self, interval, function, *args, **kwargs):
        super().__init__(daemon=True)
        self.interval = interval
        self.function = function
        self.args = args
        self.kwargs = kwargs
        self.stop_event = threading.Event()

    def run(self):
        # Wait for 'interval' seconds; returns True immediately if stop_event is set
        while not self.stop_event.wait(self.interval):
            self.function(*self.args, **self.kwargs)

    def cancel(self):
        self.stop_event.set()