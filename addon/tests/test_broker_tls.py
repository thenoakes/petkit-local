"""The embedded broker must start with its TLS listener on, on any amqtt we allow.

`start_broker` overrides amqtt's private `_create_ssl_context`, whose signature
changed from a static method to an instance method in 0.12.2. Nothing else in
the suite starts a real broker, so such a change is otherwise first noticed by
an add-on that does not come up.
"""
import asyncio
import socket
import ssl

from petkit_local.mqtt import broker as broker_module
from petkit_local.mqtt.broker import start_broker


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_a_device_can_handshake_with_the_tls_listener(tmp_path, monkeypatch):
    # The SAN lookup is irrelevant here and would otherwise touch the network.
    monkeypatch.setattr(broker_module, "_get_host_ip", lambda: None)
    tls_port = _free_port()
    broker = await start_broker(
        _free_port(), tls=True, tls_port=tls_port,
        certfile=str(tmp_path / "broker.crt"), keyfile=str(tmp_path / "broker.key"),
    )
    try:
        # What the device offers: plain RSA key exchange over TLS 1.2, which
        # Python's default server context refuses with "no shared cipher".
        client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        client.check_hostname = False
        client.verify_mode = ssl.CERT_NONE
        client.maximum_version = ssl.TLSVersion.TLSv1_2
        client.set_ciphers("AES128-GCM-SHA256:@SECLEVEL=0")
        _reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", tls_port, ssl=client), timeout=5)
        assert writer.get_extra_info("cipher")[0] == "AES128-GCM-SHA256"
        writer.close()
    finally:
        await broker.shutdown()
