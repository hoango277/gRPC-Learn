import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import chat.ChatServiceGrpc;
import chat.Chat.ChatMessage;
import chat.Chat.FileChunk;
import chat.Chat.UploadStatus;

import com.google.protobuf.ByteString;

import java.io.*;
import java.util.NoSuchElementException;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class ChatClient {
    private static final String FILE_PATH = "C:/Users/HoaNgo/Downloads/OllamaSetup.exe";
    private static final String NAME = "hoa";

    public static void main(String[] args) throws Exception {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051)
                .usePlaintext()
                .build();

        ChatServiceGrpc.ChatServiceStub async = ChatServiceGrpc.newStub(channel);

        StreamObserver<ChatMessage> chatRespIn = new StreamObserver<ChatMessage>() {
            @Override public void onNext(ChatMessage value) {
                System.out.println("[server] " + value.getText());
            }
            @Override public void onError(Throwable t) {
                System.err.println("Chat stream error: " + t.getMessage());
            }
            @Override public void onCompleted() {
                System.out.println("Chat stream completed.");
            }
        };

        StreamObserver<ChatMessage> chatReqOut = async.chat(chatRespIn);

        Thread chatInput = new Thread(() -> {
            Scanner sc = new Scanner(System.in);
            System.out.println("Type to chat. Commands: /sendfile to upload, /quit to exit.");
            while (true) {
                String line;
                try {
                    line = sc.nextLine();
                } catch (NoSuchElementException e) {
                    break;
                }
                if ("/quit".equals(line)) {
                    chatReqOut.onCompleted();
                    break;
                }
                if ("/sendfile".equals(line)) {
                    startUpload(async, FILE_PATH);
                    continue;
                }
                chatReqOut.onNext(ChatMessage.newBuilder()
                        .setSender(NAME)
                        .setText(line)
                        .build());
            }
            sc.close();
        }, "chat-input");

        chatInput.start();
        chatInput.join();

        channel.shutdown();
        if (!channel.awaitTermination(3, TimeUnit.SECONDS)) {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    private static void startUpload(ChatServiceGrpc.ChatServiceStub async, String path) {
        CountDownLatch done = new CountDownLatch(1);

        StreamObserver<UploadStatus> uploadRespIn = new StreamObserver<UploadStatus>() {
            @Override public void onNext(UploadStatus v) {
                System.out.println("Upload status: file=" + v.getFilename()
                        + " bytes=" + v.getBytesReceived()
                        + " msg=" + v.getMessage());
            }
            @Override public void onError(Throwable t) {
                System.err.println("Upload stream error: " + t.getMessage());
                done.countDown();
            }
            @Override public void onCompleted() {
                System.out.println("Upload completed.");
                done.countDown();
            }
        };

        StreamObserver<FileChunk> uploadReqOut = async.upload(uploadRespIn);

        new Thread(() -> {
            try (InputStream in = new BufferedInputStream(new FileInputStream(path))) {
                byte[] buf = new byte[3000 * 1024];
                String name = new File(path).getName();
                int n;
                while ((n = in.read(buf)) != -1) {
                    uploadReqOut.onNext(FileChunk.newBuilder()
                            .setFilename(name)
                            .setData(ByteString.copyFrom(buf, 0, n))
                            .build());
                    Thread.sleep(3000);
                }
                uploadReqOut.onCompleted();
                done.await(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                System.err.println("Upload failed: " + e.getMessage());
                try { uploadReqOut.onError(e); } catch (Exception ignore) {}
                done.countDown();
            }
        }, "upload-thread").start();
    }
}
