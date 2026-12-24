"""
RDB persistence: parsing and loading Redis binary dump files.
"""

import os
import struct
import sys
from typing import Tuple

from . import state
from .models import StoredValue
from .protocol import WIRE_ENCODING


def read_length(data: bytes, offset: int) -> Tuple[int, int]:
    """
    Decode a length-encoded integer from an RDB byte buffer.

    :param data: Raw RDB file bytes.
    :param offset: Current read position within *data*.
    :returns: ``(length, bytes_consumed)`` tuple.
    """
    first_byte = data[offset]
    type_bits = (first_byte & 0xC0) >> 6

    if type_bits == 0:
        return first_byte & 0x3F, 1
    elif type_bits == 1:
        return ((first_byte & 0x3F) << 8) | data[offset + 1], 2
    elif type_bits == 2:
        length = (
            (data[offset + 1] << 24)
            | (data[offset + 2] << 16)
            | (data[offset + 3] << 8)
            | data[offset + 4]
        )
        return length, 5
    else:
        return first_byte & 0x3F, 1


def _lzf_decompress(data: bytes, expected_length: int) -> bytes:
    """Decompress an LZF block, the format Redis uses for strings over 20 bytes."""
    out = bytearray()
    i = 0
    while i < len(data):
        control = data[i]
        i += 1
        if control < 32:  # literal run
            out += data[i : i + control + 1]
            i += control + 1
            continue
        length = control >> 5  # back-reference
        if length == 7:
            length += data[i]
            i += 1
        start = len(out) - (((control & 0x1F) << 8) | data[i]) - 1
        i += 1
        if start < 0:
            raise ValueError("corrupt LZF data")
        for j in range(start, start + length + 2):  # may overlap its own output
            out.append(out[j])
    if len(out) != expected_length:
        raise ValueError("corrupt LZF data")
    return bytes(out)


def read_string(data: bytes, offset: int) -> Tuple[str, int]:
    """
    Decode a length-prefixed or integer-encoded string from an RDB buffer.

    :param data: Raw RDB file bytes.
    :param offset: Current read position within *data*.
    :returns: ``(decoded_string, bytes_consumed)`` tuple.
    """
    length, length_bytes = read_length(data, offset)
    first_byte = data[offset]
    type_bits = (first_byte & 0xC0) >> 6

    if type_bits == 3:
        encoding_type = first_byte & 0x3F
        if encoding_type == 0:
            return str(struct.unpack("b", data[offset + 1 : offset + 2])[0]), 2
        elif encoding_type == 1:
            return str(struct.unpack("<h", data[offset + 1 : offset + 3])[0]), 3
        elif encoding_type == 2:
            return str(struct.unpack("<i", data[offset + 1 : offset + 5])[0]), 5
        elif encoding_type == 3:
            compressed_length, n1 = read_length(data, offset + 1)
            original_length, n2 = read_length(data, offset + 1 + n1)
            start = offset + 1 + n1 + n2
            end = start + compressed_length
            raw = _lzf_decompress(data[start:end], original_length)
            return raw.decode(WIRE_ENCODING), end - offset
        raise ValueError(f"unknown RDB string encoding {encoding_type}")

    string = data[offset + length_bytes : offset + length_bytes + length].decode(WIRE_ENCODING)
    return string, length_bytes + length


def load_rdb_file(file_path: str) -> None:
    """
    Populate the global data store from an RDB file.

    Only string values are supported. Loading stops with a warning at the first
    value of another type, or at corrupt data; keys read before it are kept.

    :param file_path: Absolute path to the RDB dump file.
    """
    if not os.path.exists(file_path):
        return
    try:
        with open(file_path, "rb") as f:
            _load_rdb(f.read())
    except (OSError, struct.error, ValueError, IndexError) as exc:
        print(f"Warning: stopped loading {file_path}: {exc}", file=sys.stderr)


def _load_rdb(data: bytes) -> None:
    if data[:5] != b"REDIS":
        raise ValueError("not an RDB file")

    offset = 9  # skip 5-byte magic + 4-byte version string
    expiry_ms = None

    while offset < len(data):
        opcode = data[offset]
        offset += 1

        if opcode == 0xFF:  # end of file
            return
        if opcode == 0xFE:  # database selector
            offset += read_length(data, offset)[1]
        elif opcode == 0xFD:  # expiry of the next key, in seconds
            expiry_ms = struct.unpack("<I", data[offset : offset + 4])[0] * 1000
            offset += 4
        elif opcode == 0xFC:  # expiry of the next key, in milliseconds
            expiry_ms = struct.unpack("<Q", data[offset : offset + 8])[0]
            offset += 8
        elif opcode == 0xFB:  # hash table sizes
            offset += read_length(data, offset)[1]
            offset += read_length(data, offset)[1]
        elif opcode == 0xFA:  # auxiliary metadata
            offset += read_string(data, offset)[1]
            offset += read_string(data, offset)[1]
        elif opcode == 0:  # string value
            key, consumed = read_string(data, offset)
            offset += consumed
            value, consumed = read_string(data, offset)
            offset += consumed
            with state.data_store_lock:
                state.data_store[key] = StoredValue(value=value, expiry_ms=expiry_ms)
            expiry_ms = None
        else:
            raise ValueError(f"unsupported RDB value type {opcode}")
