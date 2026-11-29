"""Send a Python function to another node over TCP and get the result back.

"""
import asyncio
import struct

import cloudpickle


async def send_msg(writer, data: bytes):
    writer.write(struct.pack("!I", len(data)) + data)   # [4-byte length][data]
    await writer.drain()


async def read_msg(reader) -> bytes:
    (length,) = struct.unpack("!I", await reader.readexactly(4))
    return await reader.readexactly(length)


async def _handle(reader, writer):
    """Receiver side: rebuild the function, run it, send the answer."""
    try:
        func, args = cloudpickle.loads(await read_msg(reader))
        loop = asyncio.get_running_loop()
        try:
            # run in a thread so a heavy function does not freeze the node
            result = await loop.run_in_executor(None, lambda: func(*args))
            reply = ("ok", result)
        except Exception as exc:
            reply = ("err", f"{type(exc).__name__}: {exc}")
        await send_msg(writer, cloudpickle.dumps(reply))
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        writer.close()


async def serve(port):
    """Start the task server on this node (TCP, same port number as UDP)."""
    return await asyncio.start_server(_handle, "127.0.0.1", port)


async def run_remote(host, port, func, *args, timeout=60):
    """Sender side: ship func to (host, port) and return its result."""
    reader, writer = await asyncio.open_connection(host, port)
    try:
        await send_msg(writer, cloudpickle.dumps((func, args)))
        status, value = cloudpickle.loads(await asyncio.wait_for(read_msg(reader), timeout))
    finally:
        writer.close()
    if status == "err":
        raise RuntimeError(value)
    return value