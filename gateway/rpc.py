from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import time

import grpc
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from telemetry import request_context

from backend import (
    InputError,
    ServerError,
    connect,
    credentials,
    execute,
    read_batch,
    transact,
)


def messages():
    pool = descriptor_pool.DescriptorPool()
    desc = descriptor_pb2.FileDescriptorSet.FromString(
        Path(__file__).with_name("rivet.desc").read_bytes()
    )
    file = pool.Add(desc.file[0])
    return {
        k: message_factory.GetMessageClass(v)
        for k, v in file.message_types_by_name.items()
    }


types = messages()


def value(item):
    result = types["Value"]()
    if item is None:
        result.null_value = True
    elif isinstance(item, bytes):
        result.bulk = item
    elif isinstance(item, str):
        result.text = item
    elif isinstance(item, bool):
        result.flag = item
    elif isinstance(item, int):
        result.integer = item
    elif isinstance(item, float):
        result.number = item
    elif isinstance(item, ServerError):
        result.error = str(item)
    elif isinstance(item, dict):
        result.mapping.SetInParent()
        for k, v in item.items():
            row = result.mapping.entries.add()
            row.key.CopyFrom(value(k))
            row.value.CopyFrom(value(v))
    else:
        items = result.set if isinstance(item, set) else result.list
        items.SetInParent()
        items.items.extend(value(v) for v in item)
    return result


def auth(context):
    return credentials(dict(context.invocation_metadata()).get("authorization"))


def abort(ctx, exc):
    message = str(exc)
    if isinstance(exc, InputError):
        status = grpc.StatusCode.INVALID_ARGUMENT
    elif isinstance(exc, OSError):
        status = grpc.StatusCode.UNAVAILABLE
        message = "upstream connection unavailable"
    elif message.startswith(("NOAUTH", "WRONGPASS")):
        status = grpc.StatusCode.UNAUTHENTICATED
    elif message.startswith("NOPERM"):
        status = grpc.StatusCode.PERMISSION_DENIED
    else:
        status = grpc.StatusCode.FAILED_PRECONDITION
    ctx.abort(status, message)


def call(request, ctx):
    try:
        with request_context(dict(ctx.invocation_metadata())):
            return value(
                execute(request.database, auth(ctx), request.name, request.args)
            )
    except (InputError, ServerError, OSError) as exc:
        abort(ctx, exc)


def transaction(request, ctx):
    try:
        if any(c.database not in (0, request.database) for c in request.commands):
            raise InputError("command database conflicts with transaction database")
        with request_context(dict(ctx.invocation_metadata())):
            return value(
                transact(
                    request.database,
                    auth(ctx),
                    [(c.name, c.args) for c in request.commands],
                    request.rollback,
                )
            )
    except (InputError, ServerError, OSError) as exc:
        abort(ctx, exc)


def watch(request, ctx):
    try:
        epoch, revision = request.epoch, request.revision
        with connect(request.database, auth(ctx)) as client:
            while ctx.is_active():
                b = read_batch(client, request.pattern or b"*", epoch, revision)
                if b.snapshot or b.revision != revision or b.epoch != epoch:
                    out = types["ChangeBatch"](
                        snapshot=b.snapshot, epoch=b.epoch, revision=b.revision
                    )
                    for r, k, v in b.changes:
                        out.changes.add(revision=r, key=k).value.CopyFrom(value(v))
                    yield out
                else:
                    time.sleep(0.1)
                epoch, revision = b.epoch, b.revision
    except (InputError, ServerError, OSError) as exc:
        abort(ctx, exc)


def start(address, cert=None, key=None):
    server = grpc.server(
        ThreadPoolExecutor(max_workers=32),
        options=[
            ("grpc.max_receive_message_length", 16 << 20),
            ("grpc.max_send_message_length", 64 << 20),
        ],
    )
    handlers = {}
    for name, request, impl, method in [
        ("Execute", "Command", call, grpc.unary_unary_rpc_method_handler),
        ("Transact", "Transaction", transaction, grpc.unary_unary_rpc_method_handler),
        ("Watch", "WatchRequest", watch, grpc.unary_stream_rpc_method_handler),
    ]:
        handlers[name] = method(
            impl,
            request_deserializer=types[request].FromString,
            response_serializer=lambda r: r.SerializeToString(),
        )
    server.add_generic_rpc_handlers(
        (grpc.method_handlers_generic_handler("rivet.v1.Store", handlers),)
    )
    if cert:
        port = server.add_secure_port(
            address,
            grpc.ssl_server_credentials(
                [(Path(key).read_bytes(), Path(cert).read_bytes())]
            ),
        )
    else:
        port = server.add_insecure_port(address)
    if not port:
        raise OSError("could not bind gRPC listener")
    server.start()
    return server
