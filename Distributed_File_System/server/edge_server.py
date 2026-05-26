import grpc
import os
import hashlib
import threading
import time
from concurrent import futures
from protofiles import filesync_pb2, filesync_pb2_grpc

EDGE_SERVER_DIR = "edge_server_files"
LOG_FILENAME = "file_version_log.txt"
VERSION_DB_FILE = "version_db.txt"

class EdgeServer(filesync_pb2_grpc.FileSyncServicer):
    def __init__(self, main_server_address, server_id):
        self.main_server = filesync_pb2_grpc.FileSyncStub(
            grpc.insecure_channel(
                main_server_address,
                options=[
                    ('grpc.max_send_message_length', 50 * 1024 * 1024),
                    ('grpc.max_receive_message_length', 50 * 1024 * 1024)
                ]
            )
        )
        self.server_id = server_id
        self.base_dir = os.path.join(EDGE_SERVER_DIR, str(server_id))
        os.makedirs(self.base_dir, exist_ok=True)
        self.log_path = os.path.join(self.base_dir, LOG_FILENAME)
        self.version_db_path = os.path.join(self.base_dir, VERSION_DB_FILE)
        self.file_versions = self._load_version_db()
        self.file_locks = {}
        self.lock = threading.Lock()
    
    def register_with_lb(self, lb_address):
        stub = filesync_pb2_grpc.LoadBalancerStub(grpc.insecure_channel(lb_address))
        stub.RegisterEdgeServer(filesync_pb2.EdgeRegistration(
            server_id=self.server_id,
            address=f"localhost:{self.port}"
        ))
        return stub

    def send_heartbeat(self, lb_stub):
        while True:
            time.sleep(5)
            try:
                lb_stub.Heartbeat(filesync_pb2.HeartbeatRequest(server_id=self.server_id))
            except:
                pass

    def _get_file_path(self, file_path):
        return os.path.join(self.base_dir, file_path.lstrip('/'))

    def _load_version_db(self):
        versions = {}
        if os.path.exists(self.version_db_path):
            with open(self.version_db_path, "r") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        parts = line.split(',')
                        if len(parts) == 2:
                            path, ver = parts
                            try:
                                versions[path.strip()] = int(ver.strip())
                            except ValueError:
                                continue
        return versions

    def _save_version_db(self):
        with open(self.version_db_path, "w") as f:
            for file_path, version in self.file_versions.items():
                f.write(f"{file_path},{version}\n")

    def _log_version(self, file_path, version, action="update"):
        entry = f"{time.strftime('%Y-%m-%d %H:%M:%S')} - {action.upper()} - File: {file_path}, Version: {version}\n"
        with open(self.log_path, 'a') as log_file:
            log_file.write(entry)

    def _update_local_version(self, file_path, version):
        self.file_versions[file_path] = version
        self._save_version_db()
        self._log_version(file_path, version, action="update")

    def _delete_local_version(self, file_path):
        if file_path in self.file_versions:
            del self.file_versions[file_path]
            self._save_version_db()
            self._log_version(file_path, 0, action="delete")

    def _get_local_version(self, file_path):
        return self.file_versions.get(file_path, 0)

    def GetFile(self, request, context):
        file_path = request.file_path
        lock = self._get_file_lock(file_path)
        
        with lock:
            try:
                physical_path = self._get_file_path(file_path)
                main_version_resp = self.main_server.CheckVersion(
                    filesync_pb2.VersionRequest(file_path=file_path)
                )
                
                if not main_version_resp.exists:
                    self._delete_local_file(file_path)
                    context.abort(grpc.StatusCode.NOT_FOUND, "File not found on main server")
                
                local_version = self._get_local_version(file_path)
                if local_version < main_version_resp.version or not os.path.exists(physical_path):
                    response = self.main_server.GetFile(
                        filesync_pb2.FileRequest(file_path=file_path)
                    )
                    self._write_local_file(file_path, response.content, response.version)
                
                content, version, file_hash = self._read_local_file(file_path)
                return filesync_pb2.FileResponse(
                    content=content,
                    version=version,
                    hash=file_hash
                )
            except Exception as e:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

    def PutFile(self, request, context):
        file_path = request.file_path
        content = request.content
        lock = self._get_file_lock(file_path)

        with lock:
            try:
                current_version = self._get_local_version(file_path)
                new_version = current_version + 1
                file_hash = hashlib.sha256(content).hexdigest()

                response = self.main_server.NotifyUpdate(
                    filesync_pb2.VersionInfo(
                        file_path=file_path,
                        version=new_version,
                        hash=file_hash,
                        content=content,
                        is_delete=False
                    )
                )

                if response.success:
                    self._write_local_file(file_path, content, new_version)
                    return filesync_pb2.Ack(success=True, message="Update successful")
                else:
                    return response
            except Exception as e:
                return filesync_pb2.Ack(success=False, message=str(e))

    def DeleteFile(self, request, context):
        file_path = request.file_path
        lock = self._get_file_lock(file_path)
        
        with lock:
            try:
                response = self.main_server.DeleteFile(request)
                if response.success:
                    self._delete_local_file(file_path)
                return response
            except Exception as e:
                return filesync_pb2.Ack(success=False, message=str(e))

    def _write_local_file(self, file_path, content, version):
        physical_path = self._get_file_path(file_path)
        os.makedirs(os.path.dirname(physical_path), exist_ok=True)
        
        with open(physical_path, 'wb') as f:
            f.write(content)
        
        self._update_local_version(file_path, version)

    def _delete_local_file(self, file_path):
        try:
            physical_path = self._get_file_path(file_path)
            if os.path.exists(physical_path):
                os.remove(physical_path)
            self._delete_local_version(file_path)
        except Exception:
            pass

    def _read_local_file(self, file_path):
        try:
            physical_path = self._get_file_path(file_path)
            if not os.path.exists(physical_path):
                return (b'', 0, '')
            
            with open(physical_path, 'rb') as f:
                content = f.read()
            version = self._get_local_version(file_path)
            file_hash = hashlib.sha256(content).hexdigest()
            return (content, version, file_hash)
        except Exception as e:
            raise ValueError(f"Error reading local file {file_path}: {e}")

    def _get_file_lock(self, file_path):
        with self.lock:
            if file_path not in self.file_locks:
                self.file_locks[file_path] = threading.Lock()
            return self.file_locks[file_path]

def serve(port, main_server_address, server_id, lb_address):
    edge = EdgeServer(main_server_address, server_id)
    edge.port = port

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10),
        options=[
            ('grpc.max_send_message_length', 50 * 1024 * 1024),
            ('grpc.max_receive_message_length', 50 * 1024 * 1024)
        ]
    )
    filesync_pb2_grpc.add_FileSyncServicer_to_server(edge, server)
    server.add_insecure_port(f'[::]:{port}')
    print(f"Edge server {server_id} on port {port}, main server: {main_server_address}")
    server.start()

    lb_stub = edge.register_with_lb(lb_address)
    threading.Thread(target=edge.send_heartbeat, args=(lb_stub,), daemon=True).start()

    server.wait_for_termination()

if __name__ == '__main__':
    import sys
    if len(sys.argv) < 5:
        print("Usage: python edge_server.py <port> <main_server_address> <server_id> <load_balancer_address>")
        exit(1)
    serve(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4])