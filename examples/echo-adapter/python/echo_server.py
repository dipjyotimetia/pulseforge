#!/usr/bin/env python3
"""PulseForge echo adapter (adapter.v0) over Unix domain socket."""

from __future__ import annotations

import argparse
import base64
import json
import os
import queue
import threading
import time
from concurrent import futures
from typing import Iterator

import grpc

from gen.contracts.adapter.v0 import adapter_pb2 as pb
from gen.contracts.adapter.v0 import adapter_pb2_grpc as pb_grpc

CONTRACT_VERSION = "0.1.0"
_STATS_INTERVAL_SEC = 1.0
_ORIGIN = time.perf_counter()


def mono_nano() -> int:
    return int((time.perf_counter() - _ORIGIN) * 1_000_000_000)


class EchoAdapter(pb_grpc.AdapterServicer):
    def Describe(self, request: pb.DescribeRequest, context: grpc.ServicerContext) -> pb.AdapterDescriptor:
        return pb.AdapterDescriptor(
            name="pulseforge-echo-python",
            contract_version=CONTRACT_VERSION,
            session_model="none",
            kinds=[pb.OperationKind(name="echo", interaction_shape="Call", json_schema='{"type":"object"}')],
            limits={
                "credit_window": "256",
                "stats_interval_nano": "1000000000",
                "deadline_grace_nano": "10000000",
            },
        )

    def Validate(self, request: pb.ValidateRequest, context: grpc.ServicerContext) -> pb.ValidateResponse:
        for k in request.kinds:
            if k.name == "step":
                return pb.ValidateResponse(ok=False, errors=["reserved kind step"])
        return pb.ValidateResponse(ok=True)

    def Prepare(self, request: pb.PrepareRequest, context: grpc.ServicerContext) -> pb.PrepareResponse:
        if not request.config:
            return pb.PrepareResponse(ready=False, error_message="config required")
        return pb.PrepareResponse(ready=True)

    def Sessions(
        self,
        request_iterator: Iterator[pb.SessionCommand],
        context: grpc.ServicerContext,
    ) -> Iterator[pb.SessionEvent]:
        for cmd in request_iterator:
            which = cmd.WhichOneof("command")
            if which == "open":
                yield pb.SessionEvent(ready=pb.SessionReady(session_key=cmd.open.session_key))
            elif which == "ping":
                yield pb.SessionEvent(pong=pb.SessionPong(mono_nano=mono_nano()))
            elif which == "close":
                return

    def Execute(
        self,
        request_iterator: Iterator[pb.ExecuteFrame],
        context: grpc.ServicerContext,
    ) -> Iterator[pb.OutcomeFrame]:
        credits = 0
        pending: list[pb.Operation] = []
        active: dict[int, threading.Event] = {}
        lock = threading.Lock()
        stop = threading.Event()
        errors = 0
        out_q: queue.SimpleQueue[pb.OutcomeFrame] = queue.SimpleQueue()

        def stats_frame() -> pb.OutcomeFrame:
            with lock:
                return pb.OutcomeFrame(
                    stats=pb.AdapterStats(
                        queue_depth=len(pending),
                        in_flight=len(active),
                        errors=errors,
                    )
                )

        def dispatch_pending() -> None:
            nonlocal credits
            while True:
                with lock:
                    if credits == 0 or not pending:
                        op = None
                    else:
                        credits -= 1
                        op = pending.pop(0)
                        cancel_evt = threading.Event()
                        active[op.op_id] = cancel_evt
                if op is None:
                    if stop.is_set():
                        return
                    time.sleep(0.002)
                    continue

                dispatched = mono_nano()
                status = pb.OK
                first = mono_nano()
                completed = mono_nano()
                captures = b""
                if op.kind != "echo":
                    status = pb.REJECTED
                else:
                    if op.payload == b"slow" and cancel_evt.wait(0.2):
                        status = pb.CANCELLED
                    elif cancel_evt.is_set():
                        status = pb.CANCELLED
                    else:
                        captures = json.dumps(
                            {"echo": base64.b64encode(op.payload).decode("ascii")}
                        ).encode("utf-8")
                        completed = mono_nano()
                out_q.put(
                    pb.OutcomeFrame(
                        outcome=pb.Outcome(
                            op_id=op.op_id,
                            status=status,
                            captures_json=captures,
                            dispatched_mono_nano=dispatched,
                            first_byte_mono_nano=first,
                            completed_mono_nano=completed,
                        )
                    )
                )
                with lock:
                    active.pop(op.op_id, None)

        def recv_loop() -> None:
            nonlocal credits
            try:
                for frame in request_iterator:
                    which = frame.WhichOneof("frame")
                    if which == "credit":
                        with lock:
                            credits += frame.credit.window_ops
                        out_q.put(pb.OutcomeFrame(credit=frame.credit))
                    elif which == "cancel":
                        c = frame.cancel
                        with lock:
                            for op_id, evt in list(active.items()):
                                if c.cancel_bound and op_id > c.cancel_bound:
                                    continue
                                if c.op_id and op_id != c.op_id:
                                    continue
                                evt.set()
                    elif which == "op":
                        with lock:
                            pending.append(frame.op)
            finally:
                stop.set()

        def stats_loop() -> None:
            while not stop.wait(_STATS_INTERVAL_SEC):
                out_q.put(stats_frame())

        threading.Thread(target=recv_loop, daemon=True).start()
        threading.Thread(target=dispatch_pending, daemon=True).start()
        threading.Thread(target=stats_loop, daemon=True).start()

        while not (stop.is_set() and out_q.empty()):
            try:
                yield out_q.get(timeout=0.1)
            except queue.Empty:
                continue

    def Subscribe(self, request: pb.SubscribeRequest, context: grpc.ServicerContext):
        return iter(())

    def Shutdown(self, request: pb.ShutdownRequest, context: grpc.ServicerContext) -> pb.ShutdownResponse:
        return pb.ShutdownResponse()


def serve(socket_path: str) -> None:
    try:
        os.unlink(socket_path)
    except FileNotFoundError:
        pass
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_AdapterServicer_to_server(EchoAdapter(), server)
    server.add_insecure_port(f"unix://{socket_path}")
    server.start()
    server.wait_for_termination()


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseForge Python echo adapter")
    parser.add_argument("--socket", default="/tmp/pulseforge-echo-python.sock")
    args = parser.parse_args()
    serve(args.socket)


if __name__ == "__main__":
    main()