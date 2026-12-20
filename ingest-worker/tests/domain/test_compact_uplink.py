"""Tests decoding the 46-byte LoRaWAN uplink into `datalogger.v1` channels.

The golden vector is shared with the firmware (`test/fixtures/lorawan.v1/all_valid.hex`)
and was built independently of both codecs.
"""

import struct
from pathlib import Path

import pytest

from ingest.domain.compact_uplink import MESSAGE_BYTES, decode_compact_uplink
from ingest.domain.payload import Channel

GOLDEN = Path(__file__).parent.parent / "fixtures" / "lorawan_v1" / "all_valid.hex"

# (source, channel, unit, tag) in wire order; the index is the validity mask bit.
LAYOUT = [
    ("BMP280", "temperature", "degC", ""),
    ("BMP280", "pressure", "hPa", ""),
    ("EMPRO", "voltage", "V", "l1"),
    ("EMPRO", "voltage", "V", "l2"),
    ("EMPRO", "voltage", "V", "l3"),
    ("EMPRO", "voltage", "V", "l12"),
    ("EMPRO", "voltage", "V", "l23"),
    ("EMPRO", "voltage", "V", "l31"),
    ("EMPRO", "current", "A", "l1"),
    ("EMPRO", "current", "A", "l2"),
    ("EMPRO", "current", "A", "l3"),
    ("EMPRO", "frequency", "Hz", ""),
    ("EMPRO", "power", "kW", "total"),
    ("EMPRO", "active_energy", "kWh", "total"),
]


def _golden() -> bytes:
    return bytes.fromhex(GOLDEN.read_text().strip())


def _message(
    *,
    version: int = 1,
    boot: int = 1,
    seq: int = 1,
    ts: int = 1700000000,
    lost: int = 0,
    mask: int = 0,
    fields: bytes = bytes(34),
) -> bytes:
    return struct.pack(">BHHIBH", version, boot, seq, ts, lost, mask) + fields


def _signed(value: int, size: int) -> bytes:
    return value.to_bytes(size, "big", signed=True)


def test_golden_header() -> None:
    uplink = decode_compact_uplink(_golden())

    assert (uplink.boot, uplink.seq, uplink.ts, uplink.lost) == (12, 345, 1700000000, 3)


def test_golden_channels_follow_the_wire_order_with_firmware_names() -> None:
    uplink = decode_compact_uplink(_golden())

    assert [(c.src, c.c, c.u, c.t) for c in uplink.channels] == LAYOUT
    assert all(c.ok for c in uplink.channels)


def test_golden_values_are_scaled_to_published_units() -> None:
    uplink = decode_compact_uplink(_golden())

    assert [c.val for c in uplink.channels] == [
        28.58,
        998.2,
        231.5,
        230.3,
        229.8,
        400.3,
        401.5,
        399.8,
        18.5,
        18.0,
        17.25,
        50.02,
        12.5,
        12345.68,
    ]


def test_channels_validate_against_the_payload_contract() -> None:
    uplink = decode_compact_uplink(_golden())

    for channel in uplink.channels:
        assert Channel.model_validate(channel.model_dump()) == channel


def test_a_clear_mask_bit_marks_the_channel_failed_without_a_value() -> None:
    temperature_only = 0b1
    uplink = decode_compact_uplink(
        _message(mask=temperature_only, fields=_signed(2150, 2) + bytes(32))
    )

    assert uplink.channels[0].ok is True
    assert uplink.channels[0].val == 21.5
    failed = uplink.channels[1:]
    assert len(failed) == 13
    assert all(not c.ok and c.val is None for c in failed)


def test_signed_fields_decode_negative_values() -> None:
    temperature_and_power = (1 << 0) | (1 << 12)
    fields = bytearray(34)
    fields[0:2] = _signed(-1234, 2)
    fields[27:30] = _signed(-1500, 3)

    uplink = decode_compact_uplink(_message(mask=temperature_and_power, fields=bytes(fields)))

    assert uplink.channels[0].val == -12.34
    assert uplink.channels[12].val == -1.5


def test_unsigned_fields_use_their_full_range() -> None:
    energy = 1 << 13
    fields = bytes(30) + b"\xff\xff\xff\xff"

    uplink = decode_compact_uplink(_message(mask=energy, fields=fields))

    assert uplink.channels[13].val == 42949672.95


def test_unsynced_clock_and_saturated_loss_counter_pass_through() -> None:
    uplink = decode_compact_uplink(_message(ts=0, lost=255))

    assert uplink.ts == 0
    assert uplink.lost == 255


def test_boot_and_sequence_are_16_bit_counters() -> None:
    uplink = decode_compact_uplink(_message(boot=0xFFFF, seq=0xFFFE))

    assert (uplink.boot, uplink.seq) == (65535, 65534)


@pytest.mark.parametrize("size", [0, 1, MESSAGE_BYTES - 1, MESSAGE_BYTES + 1])
def test_rejects_a_message_of_the_wrong_length(size: int) -> None:
    with pytest.raises(ValueError, match="46 bytes"):
        decode_compact_uplink(bytes(size))


def test_rejects_an_unknown_format_version() -> None:
    with pytest.raises(ValueError, match="version 2"):
        decode_compact_uplink(_message(version=2))


@pytest.mark.parametrize("bit", [14, 15])
def test_rejects_mask_bits_beyond_the_known_channels(bit: int) -> None:
    with pytest.raises(ValueError, match="mask"):
        decode_compact_uplink(_message(mask=1 << bit))
