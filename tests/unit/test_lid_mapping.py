"""LID -> phone mapping learned from ``<message>`` stanza attributes."""

from __future__ import annotations

from piwapp.api.messages_recv import lid_pn_from_node
from piwapp.binary import BinaryNode
from piwapp.store.sqlite_store import SqliteStore

PN = "5215555555555@s.whatsapp.net"
LID = "111111111111111@lid"


def _node(**attrs: str) -> BinaryNode:
    return BinaryNode(tag="message", attrs=attrs)


def test_group_participant_pn() -> None:
    node = _node(**{"from": "120363000000000000@g.us",
                    "participant": LID, "participant_pn": PN})
    assert lid_pn_from_node(node) == (LID, PN)


def test_direct_sender_pn() -> None:
    node = _node(**{"from": LID, "sender_pn": PN})
    assert lid_pn_from_node(node) == (LID, PN)


def test_device_suffix_is_dropped() -> None:
    """A device id is a session, not a different person."""
    node = _node(**{"from": "120363000000000000@g.us",
                    "participant": "111111111111111:7@lid",
                    "participant_pn": "5215555555555:3@s.whatsapp.net"})
    assert lid_pn_from_node(node) == (LID, PN)


def test_ignores_phone_senders() -> None:
    """A PN sender carries no mapping: the phone is already the address."""
    node = _node(**{"from": PN, "participant_pn": PN})
    assert lid_pn_from_node(node) is None


def test_ignores_missing_attributes() -> None:
    assert lid_pn_from_node(_node(**{"from": LID})) is None
    assert lid_pn_from_node(_node(**{"from": "120363000000000000@g.us",
                                     "participant": LID})) is None


def test_store_persists_mapping(tmp_path) -> None:
    store = SqliteStore(str(tmp_path / "store.db"))
    try:
        store._on_lid_mapping({"lid": LID, "pn": PN})
        store._on_lid_mapping({"lid": LID, "pn": PN})  # idempotent upsert
        row = store._db.execute(
            "SELECT pn FROM lid_map WHERE lid=?", (LID,)).fetchone()
        assert row["pn"] == PN
    finally:
        store.close()


def test_contacts_expose_phone_when_known(tmp_path) -> None:
    store = SqliteStore(str(tmp_path / "store.db"))
    try:
        store._on_messages({"messages": [{
            "key": {"remoteJid": "120363000000000000@g.us", "id": "m1",
                    "fromMe": False, "participant": LID},
            "message": None,
            "text": "hola",
            "messageTimestamp": 100,
            "pushName": "Alguien",
        }]})
        store._on_lid_mapping({"lid": LID, "pn": PN})
        contacts = store.contacts()
        assert [c["jid"] for c in contacts] == [LID]
        assert contacts[0]["name"] == "Alguien"
        assert contacts[0]["phone"] == "5215555555555"
    finally:
        store.close()
