"""Generated-style gRPC stub for schedar.worker.v1.WorkerService."""

from __future__ import annotations

from . import worker_pb2


class WorkerServiceStub:
    """Client stub for the bidirectional WorkerService/Connect RPC."""

    def __init__(self, channel) -> None:
        self.Connect = channel.stream_stream(
            "/schedar.worker.v1.WorkerService/Connect",
            request_serializer=worker_pb2.WorkerMessage.SerializeToString,
            response_deserializer=worker_pb2.SchedulerMessage.FromString,
        )
