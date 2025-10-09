import grpc
from concurrent import futures
import chat_pb2, chat_pb2_grpc

class ChatService(chat_pb2_grpc.ChatServiceServicer):
    # Bidirectional chat: nhận từng tin -> trả lời ngay
    def Chat(self, request_iterator, context):
        for msg in request_iterator:
            reply = chat_pb2.ChatMessage(
                sender="server",
                text=f"received from {msg.sender}: {msg.text}"
            )
            yield reply

    # Upload: client-streaming; cộng dồn bytes và trả về trạng thái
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
