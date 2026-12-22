"""Loopback HTTP and TLS servers for protocol tests."""

import asyncio
import socket
import ssl
from contextlib import asynccontextmanager

import trustme
import uvicorn


@asynccontextmanager
async def serve(app, cert_dir=None):
    keyfile = certfile = None
    context = None
    scheme = "http"
    if cert_dir:
        ca = trustme.CA()
        cert = ca.issue_cert("127.0.0.1")
        cert.private_key_pem.write_to_path(cert_dir / "key.pem")
        cert.cert_chain_pems[0].write_to_path(cert_dir / "cert.pem")
        context = ssl.create_default_context()
        ca.configure_trust(context)
        scheme = "https"
        keyfile = str(cert_dir / "key.pem")
        certfile = str(cert_dir / "cert.pem")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        config = uvicorn.Config(
            app,
            log_level="error",
            access_log=False,
            ssl_keyfile=keyfile,
            ssl_certfile=certfile,
        )
        runner = uvicorn.Server(config)
        task = asyncio.create_task(runner.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not runner.started:
                    if task.done():
                        await task
                        raise RuntimeError("Failed to start loopback test server")
                    await asyncio.sleep(0.01)
            yield f"{scheme}://127.0.0.1:{sock.getsockname()[1]}", context
        finally:
            runner.should_exit = True
            await task
