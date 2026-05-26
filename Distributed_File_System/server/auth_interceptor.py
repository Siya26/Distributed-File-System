import grpc
import json

class AuthInterceptor(grpc.ServerInterceptor):
    def __init__(self, users_file):
        with open(users_file, "r") as f:
            self.users = json.load(f)

    def intercept_service(self, continuation, handler_call_details):
        metadata = dict(handler_call_details.invocation_metadata)
        username = metadata.get("authorization")
        if not username or username not in self.users:
            def abort_handler(request, context):
                context.abort(grpc.StatusCode.UNAUTHENTICATED, "User not authenticated or authorized")
            return grpc.unary_unary_rpc_method_handler(abort_handler)
        return continuation(handler_call_details)