import asyncio
import os
import ssl as ssl_module
import struct
from decimal import Decimal

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from asyncmy import auth
from asyncmy.connection import Connection, LoadLocalFile, MySQLResult
from asyncmy.connection import _MySQLProtocol  # type: ignore[attr-defined]
from asyncmy.constants.COMMAND import COM_QUERY
from asyncmy.constants.SERVER_STATUS import SERVER_STATUS_NO_BACKSLASH_ESCAPES
from asyncmy.converters import decimal2literal, escape_float, escape_item
from asyncmy.cursors import Cursor
from asyncmy.errors import InternalError, OperationalError, ProgrammingError, raise_mysql_exception
from asyncmy.protocol import (
    MysqlPacket,
    pack_binary_params,
    pack_bulk_rows,
    parse_binary_rows_from_buffer,
    parse_rows_from_buffer,
    skip_packets_from_buffer,
)
from asyncmy.protocol import _format_executemany_batches  # type: ignore[attr-defined]
from asyncmy.protocol import _parse_cached_binary_result  # type: ignore[attr-defined]
from asyncmy.protocol import _parse_rows_from_buffer_as_dicts  # type: ignore[attr-defined]
from asyncmy.replication.binlogstream import BinLogStream, ReportSlave
from asyncmy.replication.events import BeginLoadQueryEvent, QueryEvent, RotateEvent
from asyncmy.replication.packets import BinLogPacket
from asyncmy.replication.row_events import RowsEvent


def _make_rsa_pem(key_size: int = 2048) -> tuple[rsa.RSAPrivateKey, bytes]:
    priv = rsa.generate_private_key(public_exponent=65537, key_size=key_size)
    pub_pem = priv.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return priv, pub_pem


def _feed(proto: _MySQLProtocol, data: bytes) -> None:
    view = proto.get_buffer(len(data))
    view[: len(data)] = data
    del view
    proto.buffer_updated(len(data))


# --- Finding #1: MysqlPacket bounds checks ---


def test_mysql_packet_rejects_truncated_reads_and_overflows():
    empty = MysqlPacket(b"", "utf8")
    for method in (
        empty.read_uint8,
        empty.read_uint16,
        empty.read_uint24,
        empty.read_uint32,
        empty.read_uint64,
        empty.read_length_encoded_integer,
        empty.read_length_coded_string,
    ):
        with pytest.raises(InternalError):
            method()
    assert empty.read_string() is None

    # Truncated integer prefixes
    assert MysqlPacket(b"\x01", "utf8").read_uint8() == 1
    with pytest.raises(InternalError):
        MysqlPacket(b"\x01", "utf8").read_uint16()
    with pytest.raises(InternalError):
        MysqlPacket(b"\x01\x02", "utf8").read_uint24()
    with pytest.raises(InternalError):
        MysqlPacket(b"\x01\x02\x03", "utf8").read_uint32()
    with pytest.raises(InternalError):
        MysqlPacket(b"\x01\x02\x03\x04\x05\x06\x07", "utf8").read_uint64()
    with pytest.raises(InternalError):
        MysqlPacket(b"\x01", "utf8").read_struct("<H")

    # Length-coded strings claiming more bytes than present (including >= 2**63)
    for bad in (
        b"\x05abc",
        b"\xfc\x01",
        b"\xfc\x10\x00abc",
        b"\xfd\x01\x02",
        b"\xfd\x10\x00\x00abc",
        b"\xfe\x01\x02\x03",
        b"\xfe" + (1 << 63).to_bytes(8, "little") + b"a",
        b"\xfe" + ((1 << 64) - 1).to_bytes(8, "little") + b"a",
    ):
        with pytest.raises(InternalError):
            MysqlPacket(bad, "utf8").read_length_coded_string()

    # Negative read must fail without mutating cursor position
    pkt = MysqlPacket(b"abcd", "utf8")
    pkt.advance(2)
    with pytest.raises(AssertionError):
        pkt.read(-1)
    assert pkt.read(2) == b"cd"


# --- Finding #4: Row parser OOB reads & signed overflow ---


def test_text_and_binary_row_parsers_reject_truncated_and_overflow_packets():
    conv = ((0, None, None),)
    conv2 = ((0, None, None), (0, None, None))
    fields2 = ["a", "b"]
    for bad_row in (
        b"\xfc\x01",
        b"\xfd\x01\x02",
        b"\xfe\x01\x02\x03",
        b"\xfe" + (1 << 63).to_bytes(8, "little") + b"x",
        b"\xfe" + ((1 << 64) - 1).to_bytes(8, "little") + b"x",
    ):
        with pytest.raises(InternalError):
            MysqlPacket(bad_row, "utf8").read_row(conv)
        # Put the malformed column second so 0xFE is not mistaken for a terminator OK packet.
        two_col = b"\x01a" + bad_row
        wire = bytearray(len(two_col).to_bytes(3, "little") + b"\x00" + two_col)
        with pytest.raises(InternalError):
            _parse_rows_from_buffer_as_dicts(wire, 0, len(wire), conv2, fields2, 0, [], True)

    # Binary fixed-width and temporal truncated rows (header: 0x00 + 1-byte null bitmap = 0x00)
    for type_code, bad_body in (
        (1, b""),  # TINY
        (2, b"\x01"),  # SHORT
        (13, b"\x01"),  # YEAR
        (4, b"\x01\x02\x03"),  # FLOAT
        (5, b"\x01" * 7),  # DOUBLE
        (3, b"\x01\x02\x03"),  # LONG
        (8, b"\x01" * 7),  # LONGLONG
        (12, b""),  # DATETIME missing length byte
        (12, b"\x02\xe8\x07"),  # DATETIME L < 4
        (10, b""),  # DATE missing length byte
        (10, b"\x03\xe8\x07\x01"),  # DATE L < 4
        (11, b""),  # TIME missing length byte
        (11, b"\x04\x00\x01\x00\x00"),  # TIME L < 8
        (11, b"\x08\x00" + (1_000_000_000).to_bytes(4, "little") + b"\x00\x00\x00"),  # TIME days
        (11, b"\x0c\x00\x00\x00\x00\x00\x00\x00\x00" + (1_000_000).to_bytes(4, "little")),  # usec
        (253, b"\xfc\x01"),  # VAR_STRING truncated 0xFC
        (253, b"\xfe" + (1 << 63).to_bytes(8, "little")),  # VAR_STRING huge 0xFE
    ):
        spec = ((type_code, False, 0, None, None),)
        with pytest.raises(InternalError):
            MysqlPacket(b"\x00\x00" + bad_body, "utf8").read_binary_row(spec)

    # Invalid calendar date returns None instead of raising ValueError inside C datetime_new
    bad_date = b"\x00\x00\x04" + (2024).to_bytes(2, "little") + bytes([2, 30])
    assert MysqlPacket(bad_date, "utf8").read_binary_row(((10, False, 0, None, None),)) == (None,)

    # Public buffer helpers validate bounds and fields length
    buf = bytearray(b"1234")
    for fn in (
        lambda: parse_rows_from_buffer(buf, -1, 4, conv, 0, []),
        lambda: parse_rows_from_buffer(buf, 0, 99, conv, 0, []),
        lambda: parse_binary_rows_from_buffer(buf, 3, 2, ((1, False, 0, None, None),), 0, []),
        lambda: skip_packets_from_buffer(buf, -1, 4, 0, 1),
        lambda: _parse_rows_from_buffer_as_dicts(buf, 0, 4, conv, [], 0, []),
    ):
        with pytest.raises(ValueError):
            fn()

    # _parse_cached_binary_result rejects non-EOF trailing metadata packet when deprecate_eof=False
    col = b"col"
    not_eof = b"\x01\x02\x03\x04\x05"
    end = b"\xfe\x00\x00\x02\x00"
    wire = bytearray(
        b"".join(
            len(p).to_bytes(3, "little") + bytes([i]) + p for i, p in enumerate((col, not_eof, end))
        )
    )
    assert (
        _parse_cached_binary_result(
            wire, 0, len(wire), 0, 2, ((8, False, 0, None, int),), False, (col,)
        )
        is None
    )


# --- Finding #2: Cleartext auth plugins & dialog round-trip cap ---


@pytest.mark.asyncio
async def test_cleartext_auth_plugins_require_tls_and_opt_in():
    conn = Connection(password="secret")
    conn._secure = False
    with pytest.raises(OperationalError, match="insecure"):
        await conn._process_auth(b"mysql_clear_password", MysqlPacket(b"", "utf8"))

    conn._secure = True
    with pytest.raises(OperationalError, match="enable_cleartext_plugin"):
        await conn._process_auth(b"mysql_clear_password", MysqlPacket(b"", "utf8"))

    # Dialog password prompt also blocked over plaintext and without opt-in
    conn._secure = False
    with pytest.raises(OperationalError, match="insecure"):
        await conn._process_auth(b"dialog", MysqlPacket(b"\x01Password: ", "utf8"))

    conn._secure = True
    with pytest.raises(OperationalError, match="enable_cleartext_plugin"):
        await conn._process_auth(b"dialog", MysqlPacket(b"\x01Password: ", "utf8"))

    # Dialog infinite loop protection
    class DummyHandler:
        def prompt(self, echo, prompt):
            return b"ok"

    conn_loop = Connection(password="secret", auth_plugin_map={"dialog": lambda c: DummyHandler()})
    conn_loop._secure = True
    conn_loop.write_packet = lambda payload: None

    async def fake_read():
        return MysqlPacket(b"\x02Next: ", "utf8")

    conn_loop.read_packet = fake_read
    with pytest.raises(OperationalError, match="Too many"):
        await conn_loop._process_auth(b"dialog", MysqlPacket(b"\x02Next: ", "utf8"))

    # mysql_old_password & non-ASCII plugin name raise clean OperationalError
    with pytest.raises(OperationalError, match="mysql_old_password"):
        await conn._process_auth(b"mysql_old_password", MysqlPacket(b"", "utf8"))
    with pytest.raises(OperationalError, match="not configured"):
        await conn._process_auth(b"\xffbad", MysqlPacket(b"", "utf8"))


# --- Finding #3: TLS certificate & hostname verification defaults ---


@pytest.mark.asyncio
async def test_ssl_defaults_verify_cert_and_hostname():
    for ssl_arg in (
        True,
        {},
        {"verify_mode": ssl_module.CERT_REQUIRED},
        {"verify_mode": "required"},
        {"verify_mode": True},
    ):
        conn = Connection(ssl=ssl_arg)
        ctx = conn._ssl_context
        assert isinstance(ctx, ssl_module.SSLContext)
        assert ctx.verify_mode == ssl_module.CERT_REQUIRED
        assert ctx.check_hostname is True

    for disable_arg in (False, "none", "false", "0", ssl_module.CERT_NONE):
        conn = Connection(ssl={"verify_mode": disable_arg})
        ctx = conn._ssl_context
        assert isinstance(ctx, ssl_module.SSLContext)
        assert ctx.verify_mode == ssl_module.CERT_NONE
        assert ctx.check_hostname is False

    with pytest.raises(ValueError):
        Connection(ssl={"verify_mode": "invalid-mode"})
    with pytest.raises(ValueError):
        Connection(ssl={"verify_mode": False, "check_hostname": True})


# --- Finding #5 & #7: NO_BACKSLASH_ESCAPES & sjis/ujis U+00A5 escaping ---


@pytest.mark.asyncio
async def test_no_backslash_escapes_sequences_and_fallback_objects():
    class CustomObj:
        def __str__(self):
            return "a'\\b"

    conn = Connection(charset="utf8mb4")
    conn.server_status = SERVER_STATUS_NO_BACKSLASH_ESCAPES
    assert conn.escape("a'\\b") == "'a''\\b'"
    assert conn.escape(("a'\\b", b"x'")) == "('a''\\b',_binary X'7827')"
    assert conn.escape(["a'b", bytearray(b"x'")]) == "('a''b',_binary X'7827')"
    assert conn.escape({"a'b"}) == "('a''b')"
    assert conn.escape(frozenset(["a'b"])) == "('a''b')"
    assert conn.escape(CustomObj()) == "'a''\\b'"


@pytest.mark.asyncio
@pytest.mark.parametrize("charset", ["sjis", "ujis"])
async def test_jis_yen_sign_escaped_to_prevent_backslash_alias(charset):
    conn = Connection(charset=charset)
    cur = conn.cursor()
    assert conn.escape("\u00a5'").encode(conn._encoding) == b"'\\\\\\''"
    assert conn.escape("foo\u00a5").encode(conn._encoding) == b"'foo\\\\'"
    assert cur.mogrify("SELECT %s", ("\u00a5'",)).encode(conn._encoding) == b"SELECT '\\\\\\''"
    assert cur.mogrify("SELECT %s", (("\u00a5'",),)).encode(conn._encoding) == b"SELECT ('\\\\\\'')"
    assert escape_item("\u00a5'", charset).encode(charset) == b"'\\\\\\''"


# --- Finding #6: Stale server_status when transitioning to 0 ---


@pytest.mark.asyncio
async def test_server_status_updates_to_zero_on_ok_and_eof():
    conn = Connection()
    proto = _MySQLProtocol(asyncio.get_running_loop())
    conn._proto = proto
    conn.server_status = SERVER_STATUS_NO_BACKSLASH_ESCAPES
    conn._next_seq_id = 1

    ok_zero = b"\x00\x00\x00\x00\x00\x00\x00"  # OK with server_status == 0
    _feed(proto, len(ok_zero).to_bytes(3, "little") + b"\x01" + ok_zero)
    await conn._read_query_result()
    assert conn.server_status == 0

    # Legacy EOF packet also updates server_status to 0
    conn._deprecate_eof = False
    conn.server_status = SERVER_STATUS_NO_BACKSLASH_ESCAPES
    result = MySQLResult(conn)
    assert result._check_packet_is_eof(MysqlPacket(b"\xfe\x00\x00\x00\x00", "utf8"))
    assert result.server_status == 0
    conn._result = result
    assert result._check_packet_is_eof(MysqlPacket(b"\xfe\x00\x00\x02\x00", "utf8"))
    assert result.server_status == 2


# --- Finding #8: sha256_password pinned key & plaintext retrieval opt-in ---


@pytest.mark.asyncio
async def test_sha256_password_respects_pinned_key_and_retrieval_flag():
    pinned_priv, pinned_pem = _make_rsa_pem()
    _, rogue_pem = _make_rsa_pem()

    conn = Connection(password="secret", server_public_key=pinned_pem)
    conn._secure = False
    conn.salt = b"12345678901234567890"
    sent: list[bytes] = []
    conn.write_packet = sent.append

    async def ok_read():
        return MysqlPacket(b"\x00\x00\x00\x02\x00\x00\x00", "utf8")

    conn.read_packet = ok_read

    await auth.sha256_password_auth(conn, MysqlPacket(b"\x01" + rogue_pem, "utf8"))
    assert conn._server_public_key == pinned_pem
    assert len(sent) == 1
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding

    decrypted = pinned_priv.decrypt(
        sent[0],
        padding.OAEP(
            mgf=padding.MGF1(algorithm=hashes.SHA1()),
            algorithm=hashes.SHA1(),
            label=None,
        ),
    )
    assert decrypted == auth._xor_password(b"secret\0", conn.salt)

    # Without allow_public_key_retrieval, plaintext fetch is refused
    conn_no_pub = Connection(password="secret")
    conn_no_pub._secure = False
    with pytest.raises(OperationalError, match="Public key retrieval"):
        await auth.sha256_password_auth(
            conn_no_pub, MysqlPacket(b"\xfe" + b"1" * 20 + b"\0", "utf8")
        )
    with pytest.raises(OperationalError, match="Public key retrieval"):
        await auth.caching_sha2_password_auth(conn_no_pub, MysqlPacket(b"\x01\x04", "utf8"))

    # Empty salt raises OperationalError instead of ZeroDivisionError
    with pytest.raises(OperationalError, match="salt"):
        auth._xor_password(b"pw", b"")

    # Non-RSA public key rejected
    ec_pub = (
        ec.generate_private_key(ec.SECP256R1())
        .public_key()
        .public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        )
    )
    with pytest.raises(OperationalError, match="RSA"):
        auth.sha2_rsa_encrypt(b"pw", b"1" * 20, ec_pub)

    # caching_sha2_password_auth strips trailing NUL and returns final OK packet
    conn_ok = Connection(password="secret", server_public_key=pinned_pem)
    conn_ok._secure = False
    conn_ok.salt = b"1" * 20
    conn_ok.write_packet = lambda data: None
    conn_ok.read_packet = ok_read
    ret = await auth.caching_sha2_password_auth(conn_ok, MysqlPacket(b"\x01\x04", "utf8"))
    assert ret.is_ok_packet()
    assert auth.scramble_caching_sha2(b"pw", b"1" * 20) == auth.scramble_caching_sha2(
        b"pw", b"1" * 20 + b"\0"
    )


# --- Finding #9 & #13 & #14 (replication) ---


@pytest.mark.asyncio
async def test_replication_slave_uuid_parameterized_and_eof_stops():
    executed: list[tuple] = []
    written: list[bytes] = []

    class FakeCursor:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def execute(self, sql, args=None):
            executed.append((sql, args))

        async def fetchone(self):
            return ("BINLOG_CHECKSUM", "NONE")

    class FakeConn:
        _next_seq_id = 0

        async def connect(self):
            return None

        async def ensure_closed(self):
            return None

        def cursor(self):
            return FakeCursor()

        def write_packet(self, payload):
            written.append(payload)

        async def read_packet(self):
            return MysqlPacket(b"\xfe\x00\x00\x02\x00", "utf8")

    conn = FakeConn()
    stream = BinLogStream(
        conn,
        conn,
        server_id=1,
        slave_uuid="bad'uuid; --",
        master_log_file="日志.000001",
        master_log_position=4,
    )
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()

    assert ("set @slave_uuid = %s", ("bad'uuid; --",)) in executed
    assert written and written[0].endswith("日志.000001".encode())

    # ReportSlave dict init & consistent packet_len truncation for >255-byte fields
    rs = ReportSlave({"hostname": "h" * 300, "username": "u" * 260, "password": "p", "port": 3306})
    encoded = rs.encoded(server_id=42)
    declared_len = struct.unpack("<I", encoded[:4])[0]
    assert declared_len == len(encoded) - 4


def test_replication_packet_and_event_bounds():
    # Negative event_size_without_header
    hdr = struct.pack("<cIBIIIH", b"\x00", 0, 1, 1, 10, 0, 0)
    with pytest.raises(ValueError, match="event size"):
        BinLogPacket(MysqlPacket(hdr, "utf8"), {}, None, False, [], None, None, None, None, False)

    # Varint > 5 bytes
    pkt = object.__new__(BinLogPacket)
    pkt._packet = MysqlPacket(b"\x80" * 10, "utf8")
    pkt.read_bytes = 0
    pkt._data_buffer = b""
    pkt.timestamp = 0
    pkt.event_type = 0
    pkt.log_pos = 0
    with pytest.raises(ValueError, match="5 bytes"):
        pkt.read_variable_length_string()

    # Deeply nested JSONB rejected before RecursionError
    with pytest.raises(ValueError, match="nesting depth"):
        pkt.read_binary_json_type(0, 10, _depth=101)

    # Truncated events
    with pytest.raises(ValueError, match="RotateEvent"):
        RotateEvent(pkt, 4, {}, None)
    with pytest.raises(ValueError, match="BeginLoadQueryEvent"):
        BeginLoadQueryEvent(pkt, 2, {}, None)
    qpkt = object.__new__(BinLogPacket)
    qpkt._packet = MysqlPacket(b"\x00" * 20, "utf8")
    qpkt.read_bytes = 0
    qpkt._data_buffer = b""
    qpkt.timestamp = 0
    qpkt.event_type = 0
    qpkt.log_pos = 0
    with pytest.raises(ValueError, match="QueryEvent"):
        QueryEvent(qpkt, 10, {}, None)

    # Zero-progress RowsEvent raises instead of spinning forever
    qpkt.read_bytes = 0
    ev = object.__new__(RowsEvent)
    ev.complete = True
    ev.event_size = 10
    ev.packet = qpkt
    ev._fetch_one_row = lambda: {}
    with pytest.raises(ValueError, match="no forward progress"):
        ev._fetch_rows()


# --- Finding #10: callproc quoting & sql_mode validation ---


@pytest.mark.asyncio
async def test_callproc_quotes_procname_and_sql_mode_validated():
    conn = Connection()
    queries: list[str] = []

    class RecordingCursor(Cursor):
        async def _query(self, q):
            queries.append(q)
            return 0

        async def nextset(self):
            return None

    cur = RecordingCursor(conn)

    await cur.callproc("db.my_proc", (1,))
    assert queries == ["SET @_db.my_proc_0=1", "CALL `db`.`my_proc`(@_db.my_proc_0)"]

    queries.clear()
    await cur.callproc("evil`(); DROP TABLE x; -- %s", ("v",))
    assert queries[0] == "SET @`_evil``(); DROP TABLE x; -- %s_0`='v'"
    assert queries[1] == "CALL `evil``(); DROP TABLE x; -- %s`(@`_evil``(); DROP TABLE x; -- %s_0`)"

    for bad_name in ("", "a..b", "a\x00b"):
        with pytest.raises(ProgrammingError):
            await cur.callproc(bad_name)

    from asyncmy.connection import _format_sql_mode

    assert _format_sql_mode("STRICT_TRANS_TABLES", conn.escape) == "'STRICT_TRANS_TABLES'"
    assert _format_sql_mode("'STRICT_TRANS_TABLES,ANSI'", conn.escape) == (
        "'STRICT_TRANS_TABLES,ANSI'"
    )
    assert _format_sql_mode("''", conn.escape) == "''"
    assert _format_sql_mode("DEFAULT", conn.escape) == "DEFAULT"
    with pytest.raises(ValueError):
        _format_sql_mode("STRICT'; DROP TABLE x; --", conn.escape)


# --- Finding #11: float -inf & special/huge Decimal ---


def test_non_finite_float_and_decimal_rejected():
    for bad_float in (float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ProgrammingError):
            escape_float(bad_float)
        with pytest.raises(ProgrammingError):
            _format_executemany_batches(b"I ", "(%s)", b"", [(bad_float,)], 1024, "utf8", False)

    for bad_dec in (
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("1e1000000000"),
    ):
        with pytest.raises(ProgrammingError):
            decimal2literal(bad_dec, None)
        with pytest.raises(ProgrammingError):
            pack_binary_params((bad_dec,), "utf8")
        with pytest.raises(ProgrammingError):
            pack_bulk_rows([(bad_dec,)], 1, "utf8")
        with pytest.raises(ProgrammingError):
            _format_executemany_batches(b"I ", "(%s)", b"", [(bad_dec,)], 1024, "utf8", False)


# --- Finding #12: local_infile restrictions & max_allowed_packet validation ---


@pytest.mark.asyncio
async def test_local_infile_restrictions_and_non_regular_files(tmp_path):
    with pytest.raises(ValueError, match="max_allowed_packet"):
        Connection(max_allowed_packet=0)
    with pytest.raises(ValueError, match="max_allowed_packet"):
        Connection(max_allowed_packet=-1)

    closed = []
    conn = Connection(local_infile=False)
    conn.close = lambda: closed.append(True)
    res = MySQLResult(conn)
    with pytest.raises(RuntimeError, match="local_infile"):
        await res._read_load_local_packet(MysqlPacket(b"\xfb/etc/passwd", "utf8"))
    assert closed == [True]

    # When local_infile=True, unexpected filename is rejected
    allowed_file = tmp_path / "ok.csv"
    allowed_file.write_bytes(b"a,b\n1,2\n")
    other_file = tmp_path / "secret.csv"
    other_file.write_bytes(b"secret\n")

    conn2 = Connection(local_infile=True)
    conn2._connected = True
    conn2._write_bytes = lambda data: None
    closed2 = []
    conn2.close = lambda: closed2.append(True)
    await conn2._execute_command(COM_QUERY, "SELECT 1")
    with pytest.raises(OperationalError, match="Unexpected LOAD DATA LOCAL INFILE"):
        await MySQLResult(conn2)._read_load_local_packet(
            MysqlPacket(b"\xfb" + os.fsencode(other_file), "utf8")
        )
    assert closed2 == [True]

    await conn2._execute_command(COM_QUERY, f"LOAD DATA LOCAL INFILE '{allowed_file}' INTO TABLE t")
    with pytest.raises(OperationalError, match="Unexpected LOAD DATA LOCAL INFILE"):
        await MySQLResult(conn2)._read_load_local_packet(
            MysqlPacket(b"\xfb" + os.fsencode(other_file), "utf8")
        )

    # Non-regular file (FIFO) rejected without blocking
    fifo = tmp_path / "pipe"
    os.mkfifo(fifo)
    sent: list[bytes] = []

    conn3 = Connection(local_infile=True)
    conn3._connected = True
    conn3._proto = _MySQLProtocol(asyncio.get_running_loop())
    conn3.write_packet = sent.append
    with pytest.raises(OperationalError):
        await LoadLocalFile(str(fifo), conn3).send_data()
    assert sent == [b""]  # terminating empty packet sent in finally

    # Regular file streams cleanly
    sent.clear()
    await LoadLocalFile(str(allowed_file), conn3).send_data()
    assert sent == [b"a,b\n1,2\n", b""]


# --- Finding #13 & #14: write_packet chunking, errors.pyx, handshake, read_timeout ---


@pytest.mark.asyncio
async def test_write_packet_chunks_at_max_packet_len():
    conn = Connection()
    conn._next_seq_id = 0
    writes: list[bytes] = []
    conn._write_bytes = writes.append

    payload = b"x" * 0xFFFFFF
    conn.write_packet(payload)
    # First chunk: 0xFFFFFF bytes (seq 0), followed by 0-byte terminator (seq 1)
    assert writes[0] == b"\xff\xff\xff\x00"
    assert len(writes[1]) == 0xFFFFFF
    assert writes[2] == b"\x00\x00\x00\x01"
    assert conn._next_seq_id == 2


@pytest.mark.asyncio
async def test_truncated_error_and_handshake_and_read_bytes_and_timeout():
    with pytest.raises(InternalError, match="Truncated error packet"):
        raise_mysql_exception(b"\xff\x01")
    with pytest.raises(OperationalError) as exc_info:
        raise_mysql_exception(b"\xff\x15\x04#280")
    assert exc_info.value.args[0] == 1045
    assert exc_info.value.sqlstate is None

    conn = Connection()
    proto = _MySQLProtocol(asyncio.get_running_loop())
    conn._proto = proto
    with pytest.raises(ValueError, match="non-negative"):
        await conn._read_bytes(-1)

    for bad_hs in (b"\x0a", b"\x0a8.0.0-no-nul", b"\x0a8.0.0\x00short"):
        conn._next_seq_id = 0
        proto.pos = proto.length = 0
        _feed(proto, len(bad_hs).to_bytes(3, "little") + b"\x00" + bad_hs)
        with pytest.raises(InternalError, match="handshake"):
            await conn._get_server_information()

    # Read timeout calls abrupt close(), not hanging ensure_closed()
    conn_to = Connection(read_timeout=0.01)
    conn_to._proto = _MySQLProtocol(asyncio.get_running_loop())
    closed = []
    conn_to.close = lambda: closed.append("close")

    async def must_not_call():
        raise AssertionError("ensure_closed should not be awaited on read timeout")

    conn_to.ensure_closed = must_not_call
    with pytest.raises(OperationalError, match="read timeout"):
        await conn_to._fill_buffer(4)
    assert closed == ["close"]
