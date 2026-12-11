import queue
import random
import sys
import threading
import time
from concurrent import futures

import grpc
from requests import get

import MPComm_pb2
import MPComm_pb2_grpc
from bank import Bank, CommandGenerator, format_command
from constMP import *
from reliableMulticast import ReliableMulticast
from totalOrderMulticast import TotalOrderMulticast

group_manager = MPComm_pb2_grpc.GroupManagerStub(
    grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_PORT)))
comparison_server = MPComm_pb2_grpc.ComparisonServerStub(
    grpc.insecure_channel(SERVER_ADDR + ':' + str(SERVER_PORT)))

start_requests = queue.Queue()

bank = Bank()
fifo_order_bank = Bank()
fifo_order_results = {}
fifo_delivery_times = {}


def apply_in_fifo_order(sender, timestamp, content):
    if isinstance(content, tuple):
        number, command = content
        fifo_order_results[(sender, timestamp)] = fifo_order_bank.apply(command)
        fifo_delivery_times[(sender, timestamp)] = time.time()


group_communication = TotalOrderMulticast(ReliableMulticast(PEER_UDP_PORT, RETRANSMIT_TIMEOUT),
                                          apply_in_fifo_order)


def get_public_ip():
    ip_address = get('https://api.ipify.org').content.decode('utf8')
    print('My public IP address is: {}'.format(ip_address))
    return ip_address


def register_with_group_manager(ip_address):
    print('Registering with group manager:', ip_address, PEER_UDP_PORT)
    group_manager.Register(MPComm_pb2.PeerAddress(ip_address=ip_address, port=PEER_UDP_PORT),
                           wait_for_ready=True)


def get_list_of_peers():
    peers = list(group_manager.ListPeers(MPComm_pb2.Empty(), wait_for_ready=True).ip_addresses)
    print('Got list of peers:', peers)
    return peers


class PeerService(MPComm_pb2_grpc.PeerServicer):
    def Start(self, request, context):
        start_requests.put((request.peer_id, request.num_messages))
        return MPComm_pb2.StartReply(status='Peer process ' + str(request.peer_id) + ' started.')


def handle_messages(my_id, all_ready):
    print('Handler is ready. Waiting for the handshakes...')
    ready_count = 0
    stop_count = 0
    log_list = []
    total_order_wait = 0
    while stop_count < N_PEERS:
        sender, timestamp, content = group_communication.deliver()
        if content == 'READY':
            ready_count += 1
            print('--- Handshake received:', sender)
            if ready_count == N_PEERS:
                print('Secondary Thread: Received all handshakes. Entering the loop to receive messages.')
                all_ready.set()
        elif content == 'STOP':
            stop_count += 1
        else:
            number, command = content
            result = bank.apply(command)
            total_order_wait += time.time() - fifo_delivery_times.pop((sender, timestamp))
            print('Applied command ' + str(number) + ' from process ' + str(sender) + ' with timestamp ' +
                  str(timestamp) + ': ' + format_command(command) + ' -> ' + result)
            log_list.append(MPComm_pb2.LoggedMessage(
                sender=sender, number=number, command=format_command(command), result=result,
                fifo_order_result=fifo_order_results.pop((sender, timestamp))))

    with open('logfile' + str(my_id) + '.log', 'w') as log_file:
        log_file.write(str([(m.sender, m.number, m.command, m.result) for m in log_list]))
    print('Average wait between FIFO delivery and total order delivery: ' +
          '{:.0f}'.format(1000 * total_order_wait / len(log_list)) + ' ms')

    print('Sending the list of messages and the bank state to the server for comparison...')
    balances = [MPComm_pb2.AccountBalance(account=account, cents=cents)
                for account, cents in sorted(bank.balances.items())]
    comparison_server.SendLog(MPComm_pb2.MessageLog(
        peer_id=my_id, messages=log_list, state_digest=bank.digest(),
        fifo_order_state_digest=fifo_order_bank.digest(), balances=balances), wait_for_ready=True)


def main():
    rpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    MPComm_pb2_grpc.add_PeerServicer_to_server(PeerService(), rpc_server)
    rpc_server.add_insecure_port('0.0.0.0:' + str(PEER_RPC_PORT))
    rpc_server.start()
    group_communication.start()

    ip_address = sys.argv[1] if len(sys.argv) > 1 else get_public_ip()
    register_with_group_manager(ip_address)
    command_generator = None
    while True:
        print('Waiting for signal to start...')
        my_id, n_msgs = start_requests.get()
        print('I am up, and my ID is:', my_id)
        if n_msgs == 0:
            break
        if command_generator is None:
            command_generator = CommandGenerator(my_id, N_PEERS)
            group_communication.join(my_id, get_list_of_peers())

        all_ready = threading.Event()
        threading.Thread(target=handle_messages, args=(my_id, all_ready)).start()
        group_communication.multicast('READY')
        print('Main Thread: Sent all handshakes.')

        all_ready.wait()

        for msg_number in range(n_msgs):
            time.sleep(random.randrange(10, 100) / 1000)
            command = command_generator.next_command()
            group_communication.multicast((msg_number, command))
            print('Sent command ' + str(msg_number) + ': ' + format_command(command))

        group_communication.multicast('STOP')

    print('Terminating.')
    rpc_server.stop(1).wait()


main()
