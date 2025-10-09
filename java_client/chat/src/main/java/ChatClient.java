import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import chat.ChatServiceGrpc;
import chat.Chat.ChatMessage;
import chat.Chat.FileChunk;
import chat.Chat.UploadStatus;

import com.google.protobuf.ByteString;

import java.io.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class ChatClient {
    private static final String FILE_PATH = "C:/Users/HoaNgo/Downloads/OllamaSetup.exe";
    private static final String NAME = "hoa";

    public static void main(String[] args) throws Exception {
        // 1 TCP connection cho nhiều stream: dùng chung 1 channel
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051).usePlaintext().build();
        ChatServiceGrpc.ChatServiceStub async = ChatServiceGrpc.newStub(channel);

        // Mở stream #1: bidi chat
        StreamObserver<ChatMessage> chatReq = async.chat(new StreamObserver<ChatMessage>() {
            @Override public void onNext(ChatMessage value) {
                System.out.println("[server] " + value.getText());
            }
            @Override public void onError(Throwable t) { }
            @Override public void onCompleted() { System.out.println("Chat stream completed."); }
        });

        // Thread nhập chat từ console
        Thread chatInput = new Thread(() -> {
            try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
                System.out.println("Type to chat. Commands: /sendfile to upload, /quit to exit.");
                while (true) {
                    String line = br.readLine();
                    if (line == null) break;
                    if ("/quit".equals(line)) { chatReq.onCompleted(); break; }
                    if ("/sendfile".equals(line)) { startUpload(async, FILE_PATH); continue; }
                    chatReq.onNext(ChatMessage.newBuilder().setSender(NAME).setText(line).build());
                }
            } catch (Exception ignored) {}
        });

        chatInput.start();
        chatInput.join();
        channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
    }

    // Mở stream #2: upload file (client-streaming) đồng thời với chat
    private static void startUpload(ChatServiceGrpc.ChatServiceStub async, String path) {
        CountDownLatch done = new CountDownLatch(1);

        StreamObserver<UploadStatus> respObs = new StreamObserver<UploadStatus>() {
            @Override public void onNext(UploadStatus v) {
                System.out.println("Upload status: file=" + v.getFilename()
                        + " bytes=" + v.getBytesReceived() + " msg=" + v.getMessage());
            }
            @Override public void onError(Throwable t) { done.countDown(); }
            @Override public void onCompleted() { System.out.println("Upload completed."); done.countDown(); }
        };

        StreamObserver<FileChunk> uploadReq = async.upload(respObs);

        new Thread(() -> {
            try (InputStream in = new BufferedInputStream(new FileInputStream(path))) {
                byte[] buf = new byte[3000*1024];
                String name = new File(path).getName();
                int n;
                while ((n = in.read(buf)) != -1) {
                    uploadReq.onNext(FileChunk.newBuilder()
                            .setFilename(name)
                            .setData(ByteString.copyFrom(buf, 0, n))
                            .build());
                    Thread.sleep(3000);
                }
                uploadReq.onCompleted();
                done.await(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {}
        }).start();
    }
}
