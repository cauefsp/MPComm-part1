import queue
from concurrent import futures

import grpc

import MPComm_pb2
import MPComm_pb2_grpc
from bank import format_cents
from constMP import *


class ComparisonServer(MPComm_pb2_grpc.ComparisonServerServicer):
    def __init__(self, received_logs):
        self.received_logs = received_logs

    def SendLog(self, request, context):
        print('Received log from peer', request.peer_id)
        self.received_logs.put(request)
        return MPComm_pb2.Empty()


def prompt_user():
    return int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))


def start_peers(peers, n_msgs):
    for peer_id, peer_ip in enumerate(peers):
        with grpc.insecure_channel(peer_ip + ':' + str(PEER_RPC_PORT)) as channel:
            request = MPComm_pb2.StartRequest(peer_id=peer_id, num_messages=n_msgs)
            reply = MPComm_pb2_grpc.PeerStub(channel).Start(request, wait_for_ready=True)
        print(reply.status)


def wait_for_logs_and_compare(received_logs, n_msgs):
    logs = [None] * N_PEERS
    message_logs = [None] * N_PEERS
    for _ in range(N_PEERS):
        message_log = received_logs.get()
        message_logs[message_log.peer_id] = message_log
        logs[message_log.peer_id] = [(m.sender, m.number) for m in message_log.messages]

    for peer_id, log in enumerate(logs):
        lost = N_PEERS * n_msgs - len(set(log))
        fifo_violations = 0
        highest_numbers = {}
        for sender, number in log:
            if number < highest_numbers.get(sender, -1):
                fifo_violations += 1
            else:
                highest_numbers[sender] = number
        print('Peer ' + str(peer_id) + ': ' + str(lost) + ' lost messages, ' + str(fifo_violations) + ' FIFO violations')

    unordered = 0
    for j in range(0, n_msgs - 1):
        first_msg = logs[0][j]
        for i in range(1, N_PEERS - 1):
            if first_msg != logs[i][j]:
                unordered += 1
                break
    print('Found ' + str(unordered) + ' unordered message rounds')
    distinct_orders = len(set(tuple(log) for log in logs))
    print('Found ' + str(distinct_orders) + ' distinct delivery order(s) among ' + str(N_PEERS) + ' replicas')
    compare_replicas(message_logs)


def count_divergent_results(message_logs, result_field):
    results = {}
    for message_log in message_logs:
        for m in message_log.messages:
            results.setdefault((m.sender, m.number), set()).add(getattr(m, result_field))
    return sum(1 for values in results.values() if len(values) > 1), len(results)


def compare_replicas(message_logs):
    total_order_states = set(m.state_digest for m in message_logs)
    total_order_divergent, n_commands = count_divergent_results(message_logs, 'result')
    fifo_order_states = set(m.fifo_order_state_digest for m in message_logs)
    fifo_order_divergent, _ = count_divergent_results(message_logs, 'fifo_order_result')
    print('Replicated bank, total order delivery: ' + str(len(total_order_states)) +
          ' distinct final state(s) among ' + str(N_PEERS) + ' replicas, ' + str(total_order_divergent) +
          ' of ' + str(n_commands) + ' commands with divergent results')
    print('Replicated bank, FIFO delivery: ' + str(len(fifo_order_states)) + ' distinct final state(s) among ' +
          str(N_PEERS) + ' replicas, ' + str(fifo_order_divergent) + ' of ' + str(n_commands) +
          ' commands with divergent results')
    print('Balances at replica 0:')
    for balance in message_logs[0].balances:
        print('  ' + balance.account + ': ' + format_cents(balance.cents))


def main():
    received_logs = queue.Queue()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    MPComm_pb2_grpc.add_ComparisonServerServicer_to_server(ComparisonServer(received_logs), server)
    server.add_insecure_port('0.0.0.0:' + str(SERVER_PORT))
    server.start()

    with grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_PORT)) as channel:
        group_manager = MPComm_pb2_grpc.GroupManagerStub(channel)
        while True:
            n_msgs = prompt_user()
            peers = list(group_manager.ListPeers(MPComm_pb2.Empty()).ip_addresses)
            print('List of Peers:', peers)
            start_peers(peers, n_msgs)
            if n_msgs == 0:
                break
            print('Now, wait for the message logs from the communicating peers...')
            wait_for_logs_and_compare(received_logs, n_msgs)
        print('Stopping.')
        group_manager.Stop(MPComm_pb2.Empty())
    server.stop(1).wait()


main()
