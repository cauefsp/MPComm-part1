import pickle
import queue
import threading
import time
from socket import socket, AF_INET, SOCK_DGRAM, SOL_SOCKET, SO_REUSEADDR


class ReliableMulticast:
    def __init__(self, port, retransmit_timeout, on_arrival=None):
        self.port = port
        self.retransmit_timeout = retransmit_timeout
        self.on_arrival = on_arrival
        self.socket = socket(AF_INET, SOCK_DGRAM)
        self.socket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
        self.socket.bind(('0.0.0.0', port))
        self.next_seq_number = 0
        self.unacked_packets = {}
        self.unacked_lock = threading.Lock()
        self.expected_seq_numbers = {}
        self.held_back_messages = {}
        self.delivered_messages = queue.Queue()

    def start(self):
        threading.Thread(target=self.receive_loop, daemon=True).start()
        threading.Thread(target=self.retransmit_loop, daemon=True).start()

    def multicast(self, sender, peers, content):
        seq = self.next_seq_number
        self.next_seq_number += 1
        packet = pickle.dumps(('MSG', sender, seq, content))
        for peer_ip in peers:
            with self.unacked_lock:
                self.unacked_packets[(peer_ip, seq)] = (packet, time.time())
                self.socket.sendto(packet, (peer_ip, self.port))
        return seq

    def deliver(self):
        return self.delivered_messages.get()

    def retransmit_loop(self):
        while True:
            time.sleep(self.retransmit_timeout / 2)
            now = time.time()
            with self.unacked_lock:
                for (peer_ip, seq), (packet, sent_time) in self.unacked_packets.items():
                    if now - sent_time > self.retransmit_timeout:
                        print('Retransmitting message', seq, 'to', peer_ip)
                        self.socket.sendto(packet, (peer_ip, self.port))
                        self.unacked_packets[(peer_ip, seq)] = (packet, now)

    def receive_loop(self):
        while True:
            packet, address = self.socket.recvfrom(4096)
            msg = pickle.loads(packet)
            if msg[0] == 'ACK':
                with self.unacked_lock:
                    self.unacked_packets.pop((address[0], msg[1]), None)
                continue

            _, sender, seq, content = msg
            self.socket.sendto(pickle.dumps(('ACK', seq)), address)
            expected_seq = self.expected_seq_numbers.get(sender, 0)
            held_back = self.held_back_messages.setdefault(sender, {})
            if seq < expected_seq or seq in held_back:
                continue

            if self.on_arrival:
                self.on_arrival(sender, seq, content)
            held_back[seq] = content
            if seq > expected_seq:
                print('Holding back message', seq, 'from process', sender, 'while waiting for', expected_seq)
                continue

            while expected_seq in held_back:
                self.delivered_messages.put((sender, expected_seq, held_back.pop(expected_seq)))
                expected_seq += 1
            self.expected_seq_numbers[sender] = expected_seq
