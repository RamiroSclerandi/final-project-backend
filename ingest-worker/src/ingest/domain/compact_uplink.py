"""Decode the fixed 46-byte LoRaWAN uplink sent by the XIAO node.

The layout mirrors `include/codec/CompactBinaryCodec.h` in the firmware: a 12-byte
header followed by 14 big-endian fields in a fixed order. A field whose validity
mask bit is clear carries no reading.
"""

from dataclasses import dataclass

from ingest.domain.payload import Channel

FORMAT_VERSION = 1
MESSAGE_BYTES = 46
_HEADER_BYTES = 12


@dataclass(frozen=True)
class _Field:
    source: str
    channel: str
    unit: str
    tag: str
    size: int
    is_signed: bool
    units_per_one: int


# Order fixes both the offsets and the mask bits; it must match the firmware.
_FIELDS: tuple[_Field, ...] = (
    _Field("BMP280", "temperature", "degC", "", 2, True, 100),
    _Field("BMP280", "pressure", "hPa", "", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l1", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l2", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l3", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l12", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l23", 2, False, 10),
    _Field("EMPRO", "voltage", "V", "l31", 2, False, 10),
    _Field("EMPRO", "current", "A", "l1", 3, False, 100),
    _Field("EMPRO", "current", "A", "l2", 3, False, 100),
    _Field("EMPRO", "current", "A", "l3", 3, False, 100),
    _Field("EMPRO", "frequency", "Hz", "", 2, False, 100),
    _Field("EMPRO", "power", "kW", "total", 3, True, 1000),
    _Field("EMPRO", "active_energy", "kWh", "total", 4, False, 100),
)
_KNOWN_MASK = (1 << len(_FIELDS)) - 1
assert _HEADER_BYTES + sum(f.size for f in _FIELDS) == MESSAGE_BYTES


@dataclass(frozen=True)
class CompactUplink:
    """Header counters and channels of one decoded uplink.

    `boot` and `seq` are the low 16 bits of the device counters; `ts` is Unix
    seconds or 0 when the clock was not synced; `lost` saturates at 255.
    """

    boot: int
    seq: int
    ts: int
    lost: int
    channels: list[Channel]


def decode_compact_uplink(data: bytes) -> CompactUplink:
    """Decode one LoRaWAN uplink into `datalogger.v1` channels.

    Args:
        data: The application payload, already decrypted and base64-decoded.

    Returns:
        The header counters and the 14 channels in wire order.

    Raises:
        ValueError: If the length, format version or validity mask is not one this
            decoder knows; the message should be archived with the error.
    """
    if len(data) != MESSAGE_BYTES:
        raise ValueError(f"LoRaWAN uplink must be {MESSAGE_BYTES} bytes, got {len(data)}")
    if data[0] != FORMAT_VERSION:
        raise ValueError(
            f"unsupported LoRaWAN uplink format version {data[0]}; this worker decodes "
            f"version {FORMAT_VERSION} only"
        )
    mask = int.from_bytes(data[10:12], "big")
    if mask & ~_KNOWN_MASK:
        raise ValueError(
            f"validity mask 0x{mask:04X} flags channels beyond the {len(_FIELDS)} this "
            "format defines"
        )

    channels: list[Channel] = []
    offset = _HEADER_BYTES
    for bit, field in enumerate(_FIELDS):
        raw = data[offset : offset + field.size]
        offset += field.size
        is_valid = bool(mask & (1 << bit))
        channels.append(_to_channel(field, raw) if is_valid else _failed_channel(field))

    return CompactUplink(
        boot=int.from_bytes(data[1:3], "big"),
        seq=int.from_bytes(data[3:5], "big"),
        ts=int.from_bytes(data[5:9], "big"),
        lost=data[9],
        channels=channels,
    )


def _to_channel(field: _Field, raw: bytes) -> Channel:
    steps = int.from_bytes(raw, "big", signed=field.is_signed)
    decimals = len(str(field.units_per_one)) - 1
    value = round(steps / field.units_per_one, decimals)
    return Channel(c=field.channel, u=field.unit, t=field.tag, src=field.source, ok=True, val=value)


def _failed_channel(field: _Field) -> Channel:
    return Channel(c=field.channel, u=field.unit, t=field.tag, src=field.source, ok=False)
