import grpc
from concurrent import futures
import time
from threading import Lock

from protofiles import filesync_pb2, filesync_pb2_grpc

class LoadBalancer(filesync_pb2_grpc.LoadBalancerServicer):
    def __init__(self):
        self.edge_servers = {}
        self.lock = Lock()
        self.server_list = []
        self.rr_index = 0

    def RegisterEdgeServer(self, request, context):
        with self.lock:
            print(f"Received registration from edge server {request.server_id} at {request.address}")
            if request.server_id not in self.edge_servers:
                self.server_list.append(request.server_id)
            self.edge_servers[request.server_id] = (request.address, time.time())
            print(f"Registered edge server {request.server_id} at {request.address}")
        return filesync_pb2.Ack(success=True, message="Registered")

    def Heartbeat(self, request, context):
        with self.lock:
            if request.server_id in self.edge_servers:
                addr = self.edge_servers[request.server_id][0]
                self.edge_servers[request.server_id] = (addr, time.time())
        return filesync_pb2.Ack(success=True)

    def GetEdgeServer(self, request, context):
        with self.lock:
            now = time.time()
            dead_servers = []
            for sid, (addr, hb) in self.edge_servers.items():
                if now - hb > 10:
                    print(f"Server {sid} is dead (last heartbeat: {hb})")
                    dead_servers.append(sid)

            for sid in dead_servers:
                print(f"Removing dead server {sid}")
                del self.edge_servers[sid]
                if sid in self.server_list:
                    self.server_list.remove(sid)

            if not self.server_list:
                context.abort(grpc.StatusCode.UNAVAILABLE, "No available edge servers")

            self.rr_index %= len(self.server_list)
            selected_sid = self.server_list[self.rr_index]
            self.rr_index = (self.rr_index + 1) % len(self.server_list)

            selected_addr = self.edge_servers[selected_sid][0]
            return filesync_pb2.EdgeServerInfo(server_id=selected_sid, address=selected_addr)

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    filesync_pb2_grpc.add_LoadBalancerServicer_to_server(LoadBalancer(), server)
    server.add_insecure_port('[::]:50051')
    print("Load Balancer running on port 50051...")
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    serve()
