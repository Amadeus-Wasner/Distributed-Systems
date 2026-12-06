import asyncio

from ludo.discovery import Discovery, default_broadcast_addresses
from ludo.server.discovery import Here, decide
from tests.harness import free_udp_port

ME = "5" * 32


def here(uuid, state="discovering", role="server"):
    return Here(uuid, "127.0.0.1", 1000, state, None, role)


def test_alone_founds_the_ring():
    assert decide([], ME) == ("found", None)


def test_lower_discovering_servers_do_not_stop_founding():
    assert decide([here("1" * 32), here("4" * 32)], ME) == ("found", None)


def test_higher_discovering_server_founds_instead():
    assert decide([here("1" * 32), here("9" * 32)], ME) == ("wait", None)


def test_join_a_server_in_the_ring_preferring_the_leader():
    member, leader = here("1" * 32, "in_ring"), here("2" * 32, "in_ring", "leader")
    assert decide([member, here("9" * 32), leader], ME) == ("join", leader)
    assert decide([member, here("9" * 32)], ME) == ("join", member)


def test_default_broadcast_addresses_include_limited_broadcast():
    addresses = default_broadcast_addresses()
    assert "255.255.255.255" in addresses
    assert all(a.endswith(".255") and not a.startswith("127.") for a in addresses)


def test_collect_gets_unicast_replies_and_ignores_other_clusters():
    """Two endpoints on one machine share the discovery port; replies reach the asker."""

    async def run():
        port = free_udp_port()
        answered = []

        def answer(msg, addr):
            answered.append(msg["type"])
            server.send({"type": "HERE", "cluster": "c", "from": "server"}, addr)

        server = Discovery("c", "server", port, ["127.255.255.255"], listen=True, on_datagram=answer)
        other = Discovery("other", "x", port, ["127.255.255.255"], listen=True, on_datagram=answer)
        client = Discovery("c", "client", port, ["127.255.255.255"], listen=False)
        for d in (server, other, client):
            await d.start()
        try:
            request = {"type": "DISCOVER", "cluster": "c", "from": "client"}
            replies = await client.collect(request, "HERE", rounds=2, interval=0.2)
        finally:
            for d in (server, other, client):
                d.close()
        assert answered == ["DISCOVER", "DISCOVER"]
        assert [msg["from"] for msg, _ in replies] == ["server", "server"]

    asyncio.run(run())
