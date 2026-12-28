package dev.schedar.sdk.proto;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/** gRPC client descriptor for {@code schedar.worker.v1.WorkerService/Connect}. */
public final class WorkerServiceGrpc {
    private WorkerServiceGrpc() {}

    public static final MethodDescriptor<WorkerProto.WorkerMessage, WorkerProto.SchedulerMessage>
            CONNECT_METHOD =
                    MethodDescriptor.<WorkerProto.WorkerMessage, WorkerProto.SchedulerMessage>newBuilder()
                            .setType(MethodDescriptor.MethodType.BIDI_STREAMING)
                            .setFullMethodName("schedar.worker.v1.WorkerService/Connect")
                            .setRequestMarshaller(
                                    new MethodDescriptor.Marshaller<>() {
                                        @Override
                                        public InputStream stream(WorkerProto.WorkerMessage value) {
                                            try {
                                                return new ByteArrayInputStream(value.toByteArray());
                                            } catch (IOException e) {
                                                throw new UncheckedIOException(e);
                                            }
                                        }

                                        @Override
                                        public WorkerProto.WorkerMessage parse(InputStream stream) {
                                            try {
                                                return WorkerProto.WorkerMessage.parseFrom(stream);
                                            } catch (IOException e) {
                                                throw new UncheckedIOException(e);
                                            }
                                        }
                                    })
                            .setResponseMarshaller(
                                    new MethodDescriptor.Marshaller<>() {
                                        @Override
                                        public InputStream stream(WorkerProto.SchedulerMessage value) {
                                            try {
                                                return new ByteArrayInputStream(value.toByteArray());
                                            } catch (IOException e) {
                                                throw new UncheckedIOException(e);
                                            }
                                        }

                                        @Override
                                        public WorkerProto.SchedulerMessage parse(InputStream stream) {
                                            try {
                                                return WorkerProto.SchedulerMessage.parseFrom(stream);
                                            } catch (IOException e) {
                                                throw new UncheckedIOException(e);
                                            }
                                        }
                                    })
                            .build();

    public static StreamObserver<WorkerProto.WorkerMessage> connect(
            Channel channel,
            CallOptions callOptions,
            StreamObserver<WorkerProto.SchedulerMessage> responseObserver) {
        return ClientCalls.asyncBidiStreamingCall(
                channel.newCall(CONNECT_METHOD, callOptions), responseObserver);
    }
}
