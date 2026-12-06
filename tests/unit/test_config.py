from ludo.config import FAST, Timings, parse_args


def test_defaults_match_spec():
    config = parse_args([])
    assert config.port == 0
    assert config.discovery_port == 50555
    assert config.cluster == "ludo"
    assert config.broadcast == ()
    assert config.game_size == 4
    assert config.timings == Timings()
    assert config.timings.hb_interval == 1.0
    assert config.timings.hb_timeout == 3.5
    assert config.timings.election_timeout == 5.0


def test_fast_preset_and_explicit_override():
    config = parse_args(["--fast", "--hb-timeout", "2.0", "--broadcast", "127.255.255.255",
                         "--broadcast", "10.0.0.255"])
    assert config.timings.hb_interval == FAST.hb_interval == 0.2
    assert config.timings.hb_timeout == 2.0
    assert config.timings.election_timeout == 1.5
    assert config.broadcast == ("127.255.255.255", "10.0.0.255")
