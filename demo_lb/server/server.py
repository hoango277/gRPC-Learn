import os, grpc
from concurrent import futures
from lb import lb_pb2, lb_pb2_grpc

ID=os.getenv("INSTANCE_ID","s1")
class S(lb_pb2_grpc.LBServiceServicer):
    def Echo(self, req, ctx): return lb_pb2.EchoReply(text=f"echo({req.text})", instance_id=ID)

g=grpc.server(futures.ThreadPoolExecutor(max_workers=8))
lb_pb2_grpc.add_LBServiceServicer_to_server(S(), g)
g.add_insecure_port(f"[::]:{int(os.getenv('PORT','50051'))}")
print(f"server {ID} on {os.getenv('PORT','50051')}")
g.start(); g.wait_for_termination()
