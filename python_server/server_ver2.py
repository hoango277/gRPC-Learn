import grpc
from concurrent import futures
import chat_pb2, chat_pb2_grpc

class ChatService(chat_pb2_grpc.ChatServiceServicer):
    def Chat(self, request_iterator, context):
        q = []
        for msg in request_iterator:
            reply = chat_pb2.ChatMessage(
                sender="server",
                text=f"received from {msg.sender}: {msg.text}"
            )
            q.append(reply)
            if len(q) == 5:
                for i in q:
                    yield i
                q.clear()

            

    def Upload(self, request_iterator, context):
        total, name = 0, ""
        for chunk in request_iterator:
            if not name:
                name = chunk.filename
            total += len(chunk.data)
            yield chat_pb2.UploadStatus(
                filename=name, bytes_received=total, message="receiving"
            )
        yield chat_pb2.UploadStatus(
            filename=name, bytes_received=total, message="OK"
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    chat_pb2_grpc.add_ChatServiceServicer_to_server(ChatService(), server)
    server.add_insecure_port("[::]:50051")
    print("🚀 Python gRPC server on :50051")
    server.start()
    server.wait_for_termination()

if __name__ == "__main__":
    serve()
