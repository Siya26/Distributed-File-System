import grpc
import os
from protofiles import filesync_pb2, filesync_pb2_grpc
from google.protobuf import empty_pb2

class FileSyncClient:
    def __init__(self, edge_server_address):
        self.channel = grpc.insecure_channel(edge_server_address)
        self.stub = filesync_pb2_grpc.FileSyncStub(self.channel)
    
    def read_file(self, remote_path, local_path):
        try:
            response = self.stub.GetFile(filesync_pb2.FileRequest(file_path=remote_path))
            with open(local_path, 'wb') as f:
                f.write(response.content)
            return True, f"File saved to {local_path}. Version: {response.version}, Hash: {response.hash}"
        except grpc.RpcError as e:
            return False, str(e)
    
    def write_file(self, local_path, remote_path):
        if not os.path.exists(local_path):
            return False, "Local file not found"
        
        with open(local_path, 'rb') as f:
            content = f.read()
        
        try:
            response = self.stub.PutFile(filesync_pb2.FileUpdate(
                file_path=remote_path,
                content=content
            ))
            return response.success, response.message
        except grpc.RpcError as e:
            return False, str(e)
    
    def delete_file(self, remote_path):
        try:
            response = self.stub.DeleteFile(filesync_pb2.FileRequest(file_path=remote_path))
            return response.success, response.message
        except grpc.RpcError as e:
            return False, str(e)
        
def get_edge_server_from_lb(lb_address="localhost:50051"):
    stub = filesync_pb2_grpc.LoadBalancerStub(grpc.insecure_channel(lb_address))
    response = stub.GetEdgeServer(empty_pb2.Empty())
    return response.address

def run_cli():
    try:
        edge_address = get_edge_server_from_lb()
        print("Connecting to edge server at:", edge_address)
        client = FileSyncClient(edge_address)
    except grpc.RpcError as e:
        print("Failed to contact load balancer:", e)
        return

    while True:
        print("\n--- FileSync CLI ---")
        print("1. Read file")
        print("2. Write file")
        print("3. Delete file")
        print("4. Exit")
        choice = input("Enter choice: ")

        if choice == "1":
            remote = input("Enter remote file path: ")
            local = input("Enter local path to save: ")
            success, msg = client.read_file(remote, local)
            if not success:
                print("Retry :(")

        elif choice == "2":
            local = input("Enter local file path to upload: ")
            remote = input("Enter remote file path: ")
            success, msg = client.write_file(local, remote)
            if not success:
                print("Retry :(")

        elif choice == "3":
            remote = input("Enter remote file path to delete: ")
            success, msg = client.delete_file(remote)
            if not success:
                print("Retry :(")

        elif choice == "4":
            break
        else:
            print("Invalid choice.")

if __name__ == "__main__":
    run_cli()