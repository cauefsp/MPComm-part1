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

group_manager = MPComm_pb2_grpc.GroupManagerStub(
    grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_PORT)))
comparison_server = MPComm_pb2_grpc.ComparisonServerStub(
    grpc.insecure_channel(SERVER_ADDR + ':' + str(SERVER_PORT)))

start_requests = queue.Queue()

bank = Bank()
arrival_order_bank = Bank()
arrival_order_results = {}


def apply_on_arrival(sender, seq, content):
    if isinstance(content, tuple):
        number, command = content
        arrival_order_results[(sender, seq)] = arrival_order_bank.apply(command)


group_communication = ReliableMulticast(PEER_UDP_PORT, RETRANSMIT_TIMEOUT, apply_on_arrival)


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
    while stop_count < N_PEERS:
        sender, seq, content = group_communication.deliver()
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
            print('Applied command ' + str(number) + ' from process ' + str(sender) + ': ' +
                  format_command(command) + ' -> ' + result)
            log_list.append(MPComm_pb2.LoggedMessage(
                sender=sender, number=number, command=format_command(command), result=result,
                arrival_order_result=arrival_order_results.pop((sender, seq))))

    with open('logfile' + str(my_id) + '.log', 'w') as log_file:
        log_file.write(str([(m.sender, m.number, m.command, m.result) for m in log_list]))

    print('Sending the list of messages and the bank state to the server for comparison...')
    balances = [MPComm_pb2.AccountBalance(account=account, cents=cents)
                for account, cents in sorted(bank.balances.items())]
    comparison_server.SendLog(MPComm_pb2.MessageLog(
        peer_id=my_id, messages=log_list, state_digest=bank.digest(),
        arrival_order_state_digest=arrival_order_bank.digest(), balances=balances), wait_for_ready=True)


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
            command_generator = CommandGenerator(my_id)

        all_ready = threading.Event()
        threading.Thread(target=handle_messages, args=(my_id, all_ready)).start()
        peers = get_list_of_peers()
        print('Sending handshake to', peers)
        group_communication.multicast(my_id, peers, 'READY')
        print('Main Thread: Sent all handshakes.')

        all_ready.wait()

        for msg_number in range(n_msgs):
            time.sleep(random.randrange(10, 100) / 1000)
            command = command_generator.next_command()
            group_communication.multicast(my_id, peers, (msg_number, command))
            print('Sent command ' + str(msg_number) + ': ' + format_command(command))

        group_communication.multicast(my_id, peers, 'STOP')

    print('Terminating.')
    rpc_server.stop(1).wait()


main()
