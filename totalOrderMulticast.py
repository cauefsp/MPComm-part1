import heapq
import queue
import threading


class TotalOrderMulticast:
    def __init__(self, reliable_multicast, on_fifo_delivery=None):
        self.reliable_multicast = reliable_multicast
        self.on_fifo_delivery = on_fifo_delivery
        self.my_id = None
        self.peers = None
        self.joined = threading.Event()
        self.clock = 0
        self.send_lock = threading.Lock()
        self.pending_messages = []
        self.acks = {}
        self.delivered_messages = queue.Queue()

    def start(self):
        self.reliable_multicast.start()
        threading.Thread(target=self.receive_loop, daemon=True).start()

    def join(self, my_id, peers):
        self.my_id = my_id
        self.peers = peers
        self.joined.set()

    def multicast(self, content):
        self.send('DATA', content)

    def deliver(self):
        return self.delivered_messages.get()

    def send(self, kind, body):
        # Timestamp and FIFO sequence number are assigned together so messages leave in timestamp order.
        with self.send_lock:
            self.clock += 1
            self.reliable_multicast.multicast(self.my_id, self.peers, (kind, self.clock, body))

    def receive_loop(self):
        self.joined.wait()
        while True:
            sender, _, (kind, timestamp, body) = self.reliable_multicast.deliver()
            with self.send_lock:
                self.clock = max(self.clock, timestamp) + 1
            if kind == 'DATA':
                if self.on_fifo_delivery:
                    self.on_fifo_delivery(sender, timestamp, body)
                heapq.heappush(self.pending_messages, (timestamp, sender, body))
                self.send('ACK', (timestamp, sender))
            else:
                self.acks.setdefault(body, set()).add(sender)
            self.deliver_acknowledged_messages()

    def deliver_acknowledged_messages(self):
        while self.pending_messages:
            timestamp, sender, content = self.pending_messages[0]
            if len(self.acks.get((timestamp, sender), ())) < len(self.peers):
                return
            heapq.heappop(self.pending_messages)
            del self.acks[(timestamp, sender)]
            self.delivered_messages.put((sender, timestamp, content))
