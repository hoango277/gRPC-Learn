import grpc
from lb import lb_pb2, lb_pb2_grpc

ch = grpc.insecure_channel("127.0.0.1:50051")   # chỉ s1
stub = lb_pb2_grpc.LBServiceStub(ch)

for i in range(9):
    r = stub.Echo(lb_pb2.EchoRequest(text=str(i)))
    print(i, "-> instance:", r.instance_id, "|", r.text)
