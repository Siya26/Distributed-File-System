# scale_test.py (fixed)
import os
import time
import random
import hashlib
import argparse
import threading
from tqdm import tqdm
import grpc
from protofiles import filesync_pb2, filesync_pb2_grpc
from google.protobuf import empty_pb2

# Configuration
MAIN_SERVER = "localhost:50052"
LOAD_BALANCER = "localhost:50051"
FILE_SIZES = [10, 20, 30, 40]  # in MB
TEST_DIR = "scale_test_files"

def generate_test_files():
    """Generate random test files of different sizes"""
    os.makedirs(TEST_DIR, exist_ok=True)
    for size in FILE_SIZES:
        file_path = os.path.join(TEST_DIR, f"test_{size}MB.bin")
        if not os.path.exists(file_path):
            with open(file_path, 'wb') as f:
                f.write(os.urandom(size * 1024 * 1024))
            print(f"Generated test file: {file_path}")

class ClientSimulator:
    def __init__(self, client_id):
        self.client_id = client_id
        self.edge_server = self.get_edge_server()
        
    def get_edge_server(self):
        channel = grpc.insecure_channel(LOAD_BALANCER)
        lb_stub = filesync_pb2_grpc.LoadBalancerStub(channel)
        return lb_stub.GetEdgeServer(empty_pb2.Empty()).address

    def run_operations(self):
        """Perform series of file operations"""
        # Create channel inside the thread
        channel = grpc.insecure_channel(self.edge_server, options=[
            ('grpc.max_send_message_length', 50 * 1024 * 1024),
            ('grpc.max_receive_message_length', 50 * 1024 * 1024)
        ])
        stub = filesync_pb2_grpc.FileSyncStub(channel)
        
        file_size = random.choice(FILE_SIZES)
        file_name = f"client_{self.client_id}_file_{file_size}MB.bin"
        local_path = os.path.join(TEST_DIR, f"test_{file_size}MB.bin")
        remote_path = f"/{file_name}"
        
        results = []
        
        try:
            # Write operation
            start = time.perf_counter()
            with open(local_path, 'rb') as f:
                content = f.read()
            response = stub.PutFile(filesync_pb2.FileUpdate(
                file_path=remote_path,
                content=content
            ))
            write_time = time.perf_counter() - start
            results.append(('write', write_time, response.success))
            
            # Read operation
            start = time.perf_counter()
            response = stub.GetFile(filesync_pb2.FileRequest(file_path=remote_path))
            read_time = time.perf_counter() - start
            received_hash = hashlib.sha256(response.content).hexdigest()
            original_hash = hashlib.sha256(content).hexdigest()
            results.append(('read', read_time, response.hash == original_hash))
            
            # Delete operation
            start = time.perf_counter()
            response = stub.DeleteFile(filesync_pb2.FileRequest(file_path=remote_path))
            delete_time = time.perf_counter() - start
            results.append(('delete', delete_time, response.success))
            
        except grpc.RpcError as e:
            results.append(('error', 0, str(e)))
            
        return (self.client_id, file_size, results)

def run_test(num_clients):
    """Run the scale test with specified number of clients"""
    generate_test_files()
    results = []
    threads = []
    
    with tqdm(total=num_clients) as pbar:
        for i in range(num_clients):
            client = ClientSimulator(i)
            thread = threading.Thread(
                target=lambda: results.append(client.run_operations()))
            thread.start()
            threads.append(thread)
            pbar.update(1)
            
        for thread in threads:
            thread.join()
    
    return analyze_results(results)

# Rest of the analyze_results() function remains the same

def analyze_results(results):
    stats = {
        'total_ops': 0,
        'success_ops': 0,
        'failed_ops': 0,
        'operation_times': {'write': [], 'read': [], 'delete': []},
        'file_sizes': {size: {'count': 0, 'success': 0} for size in FILE_SIZES}
    }
    
    for client_id, file_size, ops in results:
        stats['file_sizes'][file_size]['count'] += 1
        for op in ops:
            stats['total_ops'] += 1
            if op[0] in ['write', 'read', 'delete']:
                stats['operation_times'][op[0]].append(op[1])
                if op[2]:
                    stats['success_ops'] += 1
                    if op[0] == 'write':
                        stats['file_sizes'][file_size]['success'] += 1
                else:
                    stats['failed_ops'] += 1
    
    print("\n=== Test Results ===")
    print(f"Clients: {len(results)}")
    print(f"Total Operations: {stats['total_ops']}")
    print(f"Success Rate: {stats['success_ops']/stats['total_ops']:.2%}")
    
    print("\nOperation Latency (seconds):")
    for op in ['write', 'read', 'delete']:
        times = stats['operation_times'][op]
        if times:
            avg = sum(times)/len(times)
            print(f"{op.capitalize()} - Avg: {avg:.2f}, Min: {min(times):.2f}, Max: {max(times):.2f}")
    
    print("\nFile Size Success Rates:")
    for size in FILE_SIZES:
        total = stats['file_sizes'][size]['count']
        success = stats['file_sizes'][size]['success']
        if total > 0:
            rate = success / total
            print(f"{size}MB: {rate:.2%} ({success}/{total})")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='File Sync Scale Test')
    parser.add_argument('-c', '--clients', type=int, default=10,
                       help='Number of concurrent clients')
    args = parser.parse_args()
    
    print(f"Starting scale test with {args.clients} clients...")
    run_test(args.clients)