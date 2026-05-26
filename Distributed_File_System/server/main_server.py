import grpc
import os
import hashlib
import threading
import time
from concurrent import futures
from protofiles import filesync_pb2, filesync_pb2_grpc

MAIN_SERVER_DIR = "main_server_files"
VERSION_DB_FILE = "version_db.txt"
LOG_FILENAME = "file_version_log.txt"

class MainServer(filesync_pb2_grpc.FileSyncServicer):
    def __init__(self):
        self.lock = threading.Lock()
        os.makedirs(MAIN_SERVER_DIR, exist_ok=True)
        self.version_db_path = os.path.join(MAIN_SERVER_DIR, VERSION_DB_FILE)
        self.log_path = os.path.join(MAIN_SERVER_DIR, LOG_FILENAME)
        self.file_versions = self._load_version_db()

    def _load_version_db(self):
        versions = {}
        if os.path.exists(self.version_db_path):
            with open(self.version_db_path, "r") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        parts = line.split(',')
                        if len(parts) == 2:
                            file_path, ver = parts
                            try:
                                versions[file_path.strip()] = int(ver.strip())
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

    def _get_file_path(self, file_path):
        return os.path.join(MAIN_SERVER_DIR, file_path.lstrip('/'))

    def GetFile(self, request, context):
        with self.lock:
            file_path = request.file_path
            physical_path = self._get_file_path(file_path)
            if not os.path.exists(physical_path):
                context.abort(grpc.StatusCode.NOT_FOUND, "File not found")
            try:
                with open(physical_path, 'rb') as f:
                    content = f.read()
                version = self.file_versions.get(file_path, 0)
                file_hash = hashlib.sha256(content).hexdigest()
                return filesync_pb2.FileResponse(
                    content=content,
                    version=version,
                    hash=file_hash
                )
            except Exception as e:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

    def CheckVersion(self, request, context):
        with self.lock:
            file_path = request.file_path
            physical_path = self._get_file_path(file_path)
            try:
                if os.path.exists(physical_path):
                    with open(physical_path, 'rb') as f:
                        content = f.read()
                    version = self.file_versions.get(file_path, 0)
                    file_hash = hashlib.sha256(content).hexdigest()
                    return filesync_pb2.VersionResponse(
                        version=version,
                        hash=file_hash,
                        exists=True
                    )
                else:
                    return filesync_pb2.VersionResponse(exists=False)
            except Exception as e:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

    def NotifyUpdate(self, request, context):
        with self.lock:
            file_path = request.file_path
            physical_path = self._get_file_path(file_path)
            current_version = self.file_versions.get(file_path, 0)
            try:
                if request.is_delete:
                    if os.path.exists(physical_path):
                        os.remove(physical_path)
                    if file_path in self.file_versions:
                        del self.file_versions[file_path]
                    self._save_version_db()
                    self._log_version(file_path, 0, action="delete")
                    return filesync_pb2.Ack(success=True, message="File deleted")
                
                if request.version != current_version + 1:
                    return filesync_pb2.Ack(
                        success=False,
                        message=f"Retry after fetching the latest version. Current version: {current_version}"
                    )

                os.makedirs(os.path.dirname(physical_path), exist_ok=True)
                with open(physical_path, 'wb') as f:
                    f.write(request.content)
                self.file_versions[file_path] = request.version
                self._save_version_db()
                self._log_version(file_path, request.version, action="update")
                return filesync_pb2.Ack(success=True, message="Update accepted")
            except Exception as e:
                return filesync_pb2.Ack(success=False, message=str(e))

    def DeleteFile(self, request, context):
        with self.lock:
            file_path = request.file_path
            physical_path = self._get_file_path(file_path)
            try:
                if os.path.exists(physical_path):
                    os.remove(physical_path)
                    if file_path in self.file_versions:
                        del self.file_versions[file_path]
                    self._save_version_db()
                    self._log_version(file_path, 0, action="delete")
                    return filesync_pb2.Ack(success=True, message="File deleted")
                else:
                    return filesync_pb2.Ack(success=False, message="File not found")
            except Exception as e:
                return filesync_pb2.Ack(success=False, message=str(e))

def serve():
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        options=[
            ('grpc.max_send_message_length', 50 * 1024 * 1024),
            ('grpc.max_receive_message_length', 50 * 1024 * 1024)
        ]
    )
    filesync_pb2_grpc.add_FileSyncServicer_to_server(MainServer(), server)
    server.add_insecure_port('[::]:50052')
    print("[MainServer] Server running on port 50052")
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    serve()