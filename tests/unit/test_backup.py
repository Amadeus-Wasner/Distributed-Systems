from ludo.server.backup import Backup, BackupStore


def snap(version):
    return {"version": version}


def test_store_keeps_the_newest_version():
    store = BackupStore()
    assert store.store("g1", "gm", 3, snap(3)) == 3
    assert store.store("g1", "gm", 5, snap(5)) == 5
    assert store.store("g1", "gm", 4, snap(4)) == 5  # older: ignored, the newer one is acknowledged
    assert store.store("g1", "gm", 5, snap(5)) == 5  # the same version again (re-sent)
    assert store.backups["g1"] == Backup("gm", 5, snap(5))


def test_drop_only_by_the_gm_of_the_backup():
    store = BackupStore()
    store.store("g1", "gm", 1, snap(1))
    store.drop("g1", "other")
    assert "g1" in store.backups
    store.drop("g1", "gm")
    assert store.backups == {}


def test_retain_keeps_only_the_backups_of_our_left():
    store = BackupStore()
    store.store("g1", "old-left", 1, snap(1))
    store.store("g2", "new-left", 1, snap(1))
    store.retain("new-left")
    assert set(store.backups) == {"g2"}


def test_take_returns_the_backups_of_dead_gms():
    store = BackupStore()
    store.store("g1", "x", 7, snap(7))
    store.store("g2", "y", 2, snap(2))
    store.store("g3", "z", 1, snap(1))
    taken = store.take(["x", "y"])
    assert sorted(b.version for b in taken) == [2, 7]
    assert set(store.backups) == {"g3"}
