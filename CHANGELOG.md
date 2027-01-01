# ChangeLog

## 0.3

### 0.3.1

- Fix packet sequence errors for text queries of 33,554,429 bytes or more. Large commands
  now send an empty packet only when the final payload fills a packet exactly (#175).
- Apply a single `connect_timeout` to socket setup, the server greeting, TLS and login.
  A stalled handshake now raises `OperationalError` during `connect()` or pool creation.
  Session initialization and subsequent queries still use `read_timeout` (#176).
- Fix `OverflowError: value too large to convert to int` (and silent `-1` wraparound for
  non-`VAR_STRING` `uint32` lengths > `INT_MAX`) in `FieldDescriptorPacket.get_column_length()`
  and `FieldDescriptorPacket.description()` by using 64-bit `long long` instead of 32-bit `int`
  (#174).
- Close the connection when a client-side exception aborts mid-result-set reading or a packet
  sequence mismatch occurs, preventing unread packets from leaving pooled connections out of
  sync for subsequent commands (while keeping connections open on valid server ERR packets)
  (#174).
- Add Linux `riscv64` wheel builds (#173) and update the license to MITNC-1.1.

### 0.3.0

#### Security

- Fix SQL injection on legacy multibyte charsets (`gbk`, `gb18030`, `big5`, `sjis`, `cp932`)
  caused by `surrogateescape` query encoding turning lone surrogates (such as `\udc81`) into raw
  lead bytes. All text query encoding (`Connection.query()`, `_execute_text_cursor()`,
  `Cursor._do_execute_many()`, `_format_executemany_batches()`) now encodes strictly and raises
  `UnicodeEncodeError` on lone surrogates. Thanks to Tomás Perestrelo (@thicccat688) for
  reporting this vulnerability.
- Serialize `bytes` and `bytearray` parameters as hexadecimal `_binary X'...'` literals
  (aligned with PyMySQL 1.2.1+), closing the matching multibyte and `NO_BACKSLASH_ESCAPES`
  injection paths for binary parameters.
- Escape `U+00A5` (`¥`, encoded to single byte `0x5C` by Python's `sjis` and `ujis` codecs) as
  `\\` on `sjis`/`ujis` connections so valid Unicode strings cannot escape following quotes.
- Propagate `NO_BACKSLASH_ESCAPES` to sequence elements (`tuple`, `list`, `set`, `frozenset`)
  and fallback objects, allow non-tuple iterables in `escape_sequence()`, and respect custom
  `str`/`bytes` encoders in `mapping`.
- Track `MySQLResult._has_server_status` across both OK and legacy EOF packets so transitions to
  `server_status == 0` (such as clearing `NO_BACKSLASH_ESCAPES` when `autocommit=False`) clear
  stale status flags instead of leaving quoting mode out of sync.
- Backtick-quote `Cursor.callproc()` procedure names and user variables, validate `sql_mode`
  against an allowlist, and parameterize `BinLogStream` `slave_uuid`.
- Reject non-finite text `float` values (`inf`, `-inf`, `nan`) and non-finite or excessive-exponent
  `Decimal` values (`abs(adjusted()) > 1000`) with `ProgrammingError`.
- Add bounds and unsigned-length overflow checks across `MysqlPacket`, text/dict/binary row
  parsers, public buffer helpers, error packets, and server handshake parsing; free heap-allocated
  column specs on error.
- Keep `ssl.create_default_context()` certificate and hostname verification enabled by default
  for `ssl=True` and `ssl={}`, support `ssl.VerifyMode`, reject invalid `verify_mode` values,
  add `connect_timeout` and socket cleanup to STARTTLS upgrades, and stop `ssl={}` from silently
  connecting in plaintext.
- Refuse `mysql_clear_password` and `dialog` automatic password prompts over insecure channels;
  require `enable_cleartext_plugin=True` over TLS/TCP (Unix sockets unaffected) and cap `dialog`
  authentication at 16 round-trips.
- Preserve caller-pinned `server_public_key` during `sha256_password` auth, require
  `allow_public_key_retrieval=True` to fetch unauthenticated RSA public keys over plaintext,
  validate RSA key type/size (`>= 1024` bits) and non-empty salts, strip trailing salt NUL bytes,
  and return the final packet in `caching_sha2_password_auth()`.
- Restrict `LOAD DATA`/`LOAD XML LOCAL INFILE` responses to filenames present in the active
  query, close on unexpected requests, require regular files via `O_NONBLOCK` + `fstat()`, read
  chunks via executor, and reject `max_allowed_packet <= 0`.
- Split payloads at `MAX_PACKET_LEN` (`0xFFFFFF`) in `Connection.write_packet()`, route binlog
  dump packets through `write_packet()` with UTF-8 byte lengths, truncate `ReportSlave` fields
  consistently before computing packet length, cap receive buffer and multi-packet reassembly size,
  close abruptly on read timeout, and guard replication EOF termination, row forward progress,
  varint length (`<= 5` bytes), and JSONB nesting depth (`<= 100`).

#### Breaking Changes

- **`allow_public_key_retrieval` now defaults to `False`:** plaintext TCP connections to MySQL
  8.0+/9.x (`caching_sha2_password` / `sha256_password`) whose auth cache is cold now raise
  `OperationalError(2061)` unless TLS is enabled (`ssl=True`), `server_public_key` is pinned, or
  `allow_public_key_retrieval=True` is passed explicitly.
- **`ssl=True` and `ssl={}` now verify certificates and hostnames by default:** connecting to
  servers with self-signed certificates without `ca` now raises `SSLCertVerificationError`; pass
  `ca` or explicitly opt out with `ssl={"verify_mode": False}`. `ssl={}` now enables TLS instead
  of silently falling back to plaintext.
- **`enable_cleartext_plugin` now defaults to `False`:** TCP connections using
  `mysql_clear_password` or `dialog` password prompts now require `enable_cleartext_plugin=True`
  (over TLS).
- Lone surrogates in SQL/string parameters now raise `UnicodeEncodeError`, `bytes`/`bytearray`
  escape to `_binary X'...'`, `sql_mode` rejects non-identifier expressions, `local_infile=True`
  rejects unexpected paths and non-regular files, and `BinLogStream` raises `StopAsyncIteration`
  on EOF instead of reconnecting in an infinite loop.

#### Other Changes (includes 0.2.19-rc1 / 0.2.19-rc2)

- Fix `Connection.set_charset()` accessing nonexistent `._encoding` attribute instead of `.encoding`.
- Fix `CLIENT_DEPRECATE_EOF` result-set termination misidentifying text-protocol rows whose
  first column is >= 16 MiB (which also begin with a `0xFE` 8-byte length prefix) as the
  terminating OK packet, which dropped rows and left the connection out of sync (#172).
- Add a single-buffer cached-metadata fast path and stack-buffer `COM_QUERY` sending for
  `Cursor` and `DictCursor` text queries, cutting pooled text point-query latency by ~33%
  (beating both Go `go-sql-driver/mysql` and Rust `mysql_async` on uvloop).
- Inline C parsers for `float`, `DATETIME`, `DATE`, and `TIME`/`timedelta` in text row
  parsing, pre-compile text and binary column specs per batch, compact receive buffers
  in-place with `memmove`, and avoid per-chunk `MysqlPacket` allocations on read boundaries.
- Stream `DictCursor` rows directly into presized dicts during packet reads and enable C
  bulk dict conversion in `SSDictCursor.fetchall()` / `fetchmany()`.
- Add a C-level batch SQL serializer for positional `INSERT`/`REPLACE` `executemany()` calls
  and cache `asyncio.Condition._lock` on `Pool` for faster uncontended checkouts.
- Refresh the Python-driver and 72-round cross-language benchmark results and charts.

## 0.2

### 0.2.18

- Drop the traceback, context and cause of the exception kept by `connection_lost`. They
  reference the transport, which references the protocol, so every dropped connection
  (protocol, buffers and, for TLS, the SSL transport and its state) stayed alive until a full
  gc pass. Idle processes that recycle pooled TLS connections grew steadily (#171).
- Fix `BufferError: Existing exports of data` when fetching a row larger than 256 KiB on
  Windows (`ProactorEventLoop`). The receive buffer now grows into a replacement buffer
  instead of resizing a bytearray the transport still holds (#170).
- Keep the receive buffer shared across TLS reads, so successive SSL records fill one
  contiguous buffer instead of being split across copies.
- Optimize pooled prepared-query execution and refresh the benchmark suite.
- Drop Python 3.9 support; asyncmy now requires Python 3.10 or newer.

### 0.2.17

- Preserve negative `timedelta` values, including subsecond durations, when binding
  text-protocol parameters to `TIME` columns (#166).
- Drain every unread streaming result before advancing, closing the cursor, or sending
  another command. Discard abandoned streaming connections during finalization without
  creating unawaited cleanup coroutines (#165).
- Build wheels for Python 3.15 and free-threaded 3.15t. cibuildwheel 4 no longer builds
  free-threaded 3.13t, so 3.13t wheels are dropped and pip builds asyncmy from the sdist there.

### 0.2.16

- Make `Connection.ensure_closed()` tear the connection down locally instead of raising
  `OperationalError(2006)` when the server already closed the stream, so pool invalidation of a
  dead connection (e.g. SQLAlchemy `do_terminate`) no longer fails.
- Fix `SSDictCursor` returning tuples instead of dictionaries, and honor custom `dict_type`
  subclasses when fetching unbuffered rows (#164).

### 0.2.15

- Fix `read_timeout` losing data, EOF, or error notifications when the transport callback
  runs before the read waiter is registered, notably on Python 3.9/3.10 (#155).
- Close the in-flight connection when `Pool.wait_closed()` is cancelled, and serialize
  concurrent drainers so shutdown cannot report completion before connections close (#156).
- Raise DBAPI `OperationalError` for writes to closed transports (including uvloop) so
  SQLAlchemy's `pool_pre_ping` can recognize the disconnect and replace the connection (#158).
- Fix `Pool.wait_closed()` blocking forever when the last connection was released while inside a
  transaction or after disconnecting, and notify pool waiters when a pool-filling `connect()`
  raises (#154).
- Fix `Pool.terminate()` not notifying `wait_closed()` waiters parked on the pool's condition, so
  a `wait_closed()` call already in flight when `terminate()` runs would hang forever even though
  the pool was fully drained (#157).

### 0.2.14

- Set the PEP 249 module globals `apilevel`, `threadsafety` and `paramstyle`, and export the
  exception classes from `asyncmy` (#77).
- Expose the server's SQLSTATE on exceptions as `MySQLError.sqlstate`; `args` is unchanged (#138).
- Fix `ssl=True` silently connecting in plaintext: it now builds a default TLS context, and an
  ssl argument that is neither `True`, a dict, nor an `ssl.SSLContext` raises `ValueError`
  instead of disabling TLS (#90).
- `Connection.cursor()` is now awaitable, so aiomysql's `cur = await conn.cursor()` spelling
  works; `conn.cursor()` and `async with conn.cursor()` are unaffected (#145).
- Add `Gtid.__hash__` / `GtidSet.__hash__` — defining `__eq__` had made `Gtid` unhashable, which
  made `GtidSet` (and therefore GTID replication) unusable (#59).
- Declare the Cython modules free-threading compatible. Without this, importing asyncmy
  re-enables the GIL for the whole process on a free-threaded build. Module-level state is built
  during import and read-only afterwards; this does not make a single `Connection`/`Cursor` safe
  to share between threads. Requires Cython 3.1+, and CI now runs the suite on 3.14t.
  Thanks @honglei (#151).
- Read the version from the installed package metadata instead of repeating it in
  `asyncmy/version.py`, so `pyproject.toml` is the single source and the `_client_version` the
  server sees cannot drift. Thanks @waketzheng (#149).
- Ship type information (PEP 561): `py.typed` plus `.pyi` stubs for the Cython modules, so
  mypy and Pylance see real signatures instead of nothing. `make stubs` regenerates them and
  `make check` runs `stubtest`, which fails on any drift from the compiled modules (#78).
- Add `connect(password_creator=...)`: a callable consulted before every connection attempt,
  including the ones a pool makes when it recycles or reconnects, so short-lived credentials such
  as AWS RDS IAM tokens can be refreshed. May return an awaitable. Thanks @DolevGabay (#139).
- Fix `ping(reconnect=True)` never actually reconnecting: `_connected` stayed set when the ping
  failed, so `connect()` returned early and the follow-up ping ran on the dead connection.
- Add `connect(query_callback=...)`, called as `callback(cursor, query, elapsed_ms)` after every
  statement. Lets statement logging go somewhere other than `echo`'s hardcoded INFO line — a
  slow-query log, a tracing span, a different level. `executemany`/`callproc` report once per
  call. Independent of `echo`, which is unchanged (#81, #69).
- Add `connect(sock=...)`: speak MySQL over a socket the caller has already connected. Combined
  with `ssl` the TLS handshake runs before the MySQL handshake instead of being negotiated
  in-protocol, which is what connectors fronting the server with a TLS proxy need (#71).
- Mark the connection secure after the TLS handshake. `_secure` was only set for unix sockets, so
  `caching_sha2_password` full authentication over TLS took the RSA branch instead of sending the
  password in the clear, and the server rejected it with `1045 Access denied` (#117).

### 0.2.13

- Add server-side prepared statements (binary protocol): `stmt = await conn.prepare(sql)`,
  `await stmt.execute(args)`. Parameters are sent in binary form (no client-side escaping)
  and results are parsed from the binary protocol — no text parsing for numeric/temporal
  columns. Large scans are ~35% faster than the text protocol; on the cross-language
  benchmark asyncmy's binary scan is now the fastest, ahead of go-sql-driver and mysql_async.
- Add transparent statement cache: `connect(stmt_cache_size=N)` makes plain
  `cursor.execute("... %s ...", args)` run as cached server-side prepared statements
  (binary protocol) with silent text-protocol fallback for unpreparable queries.
  Opt-in because FLOAT columns return the exact stored value under the binary protocol.
- Replace StreamReader with a custom `asyncio.BufferedProtocol`: incoming bytes land
  directly in the parse buffer (zero-copy receive, no per-read Future round-trips).
- Cache prepared-statement column metadata: repeated executes skip re-parsing column
  definition packets entirely (C-level packet skipping).
- SSCursor now bulk-parses buffered rows (unbuffered scans ~10% faster on top of 0.2.12's 2.8x).
- DictCursor builds row dicts at C level.
- Fix `LOAD DATA LOCAL INFILE` sending (`await` on a non-coroutine) and add write backpressure.
- Build Linux aarch64 wheels.
- Negotiate `CLIENT_DEPRECATE_EOF`: one packet less per result set and per prepare
  (both MySQL 5.7.5+ and MariaDB support it; legacy EOF path kept for older servers).
- MariaDB: support `COM_STMT_BULK_EXECUTE` — `executemany` binds all rows in binary
  form in one round-trip when `stmt_cache_size` is enabled (automatic text fallback);
  also available explicitly via `stmt.execute_bulk(rows)`.
- Fix `conftest.py` ignoring a non-default `MYSQL_PORT`.

### 0.2.12

- Major performance improvement: buffered packet reading, C-level bulk row parsing,
  pointer-based protocol reads, direct cell decoding via CPython C-API, zero-decode
  numeric/temporal columns, escape fast path. Large result sets are 5-15x faster;
  asyncmy now ranks #1 in all benchmarks, details see [benchmark/README.md](benchmark/README.md).
- Fix `OKPacketWrapper.message` containing 2 stray bytes (read_struct position bug).
- Fix `LoadLocalPacketWrapper` missing attribute declarations (LOAD DATA LOCAL crash).
- Fix potential integer overflow of `rowcount`/`insert_id` on unbuffered cursors and Windows.
- Benchmark suite now uses warmup + best-of-3 methodology.
- Security: remove unsafe `escape_dict` — dict keys could reach SQL unescaped (CVE-2025-65896). (#134, #135, thanks @Cycloctane)
- Fix `AttributeError: 'Connection' object has no attribute 'ssl'` in `sha256_password` auth branch. (#147, #148, thanks @shychee)
- Support MySQL 8.0.19+ `INSERT ... AS alias ON DUPLICATE KEY UPDATE` syntax in `executemany`. (#116, #120, thanks @MarkReedZ)
- Pool closes idle/recycled connections with QUIT instead of aborting the TCP stream. (#112, #113, thanks @Cycloctane)
- Fix `OverflowError` when escaping ints outside the signed 64-bit range, e.g. unsigned BIGINT `2**64-1`. (#35, #127)
- Close connection when a query is cancelled mid-read to prevent stale results leaking into pooled reuse. (#107, #108)
- Use `setuptools` instead of deprecated `distutils` in build. (#106, thanks @tijuca)

### 0.2.11

- Fix `'Connection' object has no attribute '_auth_plugin_name'` (#86)

### 0.2.10

- Fix ssl context pass bool.
- Fix missing `*.whl` for Python 3.12 (#94)
- Fix SSL handshake error with MySQL server v8.0.34+. (#80)

### 0.2.9

- Added support for SSL context creation via `ssl` parameter using a dictionary containing `mysql_ssl_set` parameters. (
  #64)
- Fix bug with fallback encoder in the `escape_item()` function. (#65)

### 0.2.8

- Fix sudden loss of float precision. (#56)
- Fix pool `echo` parameter not apply to create connection. (#62)
- Fix replication reconnect.

### 0.2.7

- Fix `No module named 'asyncmy.connection'`.

### 0.2.6

- Fix raise_mysql_exception (#28)
- Implement `read_timeout` and remove `write_timeout` parameters (#44)

### 0.2.5

- Revert `TIME` return `datetime.time` object. (#37)

### 0.2.4

- Fix `escape_string` for enum type. (#30)
- `TIME` return `datetime.time` object.

### 0.2.3

- Fix `escape_sequence`. (#20)
- Fix `connection.autocommit`. (#21)
- Fix `_clear_result`. (#22)

### 0.2.2

- Fix bug. (#18)
- Fix replication error.

### 0.2.1

- Fix `binlogstream` await. (#12)
- Remove `loop` argument. (#15)
- Fix `unix_socket` connect. (#17)

### 0.2.0

- Fix `cursor.close`.

## 0.1

### 0.1.9

- Force int `pool_recycle`.
- Fix `echo` option.
- Fix bug replication and now don't need to connect manual.

### 0.1.8

- Fix pool recycle. (#4)
- Fix async `fetchone`, `fetchall`, and `fetchmany`. (#7)

### 0.1.7

- Fix negative pk. (#2)

### 0.1.6

- Bug fix.

### 0.1.5

- Remove `byte2int` and `int2byte`.
- Fix warning for sql_mode.

### 0.1.4

- Add replication support.

### 0.1.3

- Fix pool.

### 0.1.2

- Fix build error.

### 0.1.1

- Fix build error.

### 0.1.0

- Release first version.
