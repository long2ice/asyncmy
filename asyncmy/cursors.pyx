# cython: freethreading_compatible=True
# Declares the module safe to import without re-enabling the GIL on
# free-threaded CPython. Module-level state (encoders/decoders, error_map,
# charset tables, escape table) is built during import and read-only after;
# per-connection state lives on the instances. It does NOT make a single
# Connection/Cursor safe to share between threads.
cimport cython
import logging
import operator
import re
import time
import typing

from cpython.dict cimport PyDict_SetItem
from cpython.list cimport PyList_GET_ITEM, PyList_New, PyList_SET_ITEM
from cpython.object cimport PyObject
from cpython.ref cimport Py_INCREF
from cpython.tuple cimport PyTuple_GET_ITEM, PyTuple_New, PyTuple_SET_ITEM

from . import converters, errors
from ._compat cimport _class_method_is
from .connection cimport _ConnectionState
from .constants.SERVER_STATUS import SERVER_STATUS_NO_BACKSLASH_ESCAPES
from .protocol cimport _format_executemany_batches

cdef extern from *:
    """
    static inline PyObject* asyncmy_dict_new_presized(Py_ssize_t minused) {
    #if CYTHON_COMPILING_IN_CPYTHON && !defined(Py_LIMITED_API)
        return _PyDict_NewPresized(minused);
    #else
        return PyDict_New();
    #endif
    }
    """
    dict asyncmy_dict_new_presized(Py_ssize_t minused)

cdef dict _DEFAULT_ENCODERS = {
    k: v for (k, v) in converters.conversions.items() if type(k) is not int
}
cdef object _escape_string = converters.escape_string

#: Regular expression for :meth:`Cursor.executemany`.
#: executemany only supports simple bulk insert.
#: You can use it to load large dataset.
RE_INSERT_VALUES = re.compile(
    r"\s*((?:INSERT|REPLACE)\b.+\bVALUES?\s*)"
    + r"(\(\s*(?:%s|%\([^)]+\)s)\s*(?:,\s*(?:%s|%\([^)]+\)s)\s*)*\))"
    + r"(\s*(?:(?:AS|ON DUPLICATE).*)?);?\s*\Z",
    re.IGNORECASE | re.DOTALL,
)
_RE_SAFE_PROC_VAR = re.compile(r"\A[A-Za-z0-9_$.]+\Z")
_RE_QUOTED_PROC = re.compile(r"\A`(?:[^`]|``)+`(?:\.`(?:[^`]|``)+`)*\Z")


cdef tuple _format_callproc_names(object procname, Py_ssize_t nargs):
    if not isinstance(procname, str) or not procname or "\x00" in procname:
        raise errors.ProgrammingError("Invalid stored procedure name")
    cdef str pname = <str> procname
    cdef str call_name, escaped_var
    if _RE_QUOTED_PROC.match(pname):
        call_name = pname
    else:
        parts = pname.split(".")
        if any(not part for part in parts):
            raise errors.ProgrammingError("Invalid stored procedure name")
        call_name = ".".join("`%s`" % part.replace("`", "``") for part in parts)
    if _RE_SAFE_PROC_VAR.match(pname):
        var_names = ["@_%s_%d" % (pname, i) for i in range(nargs)]
    else:
        escaped_var = pname.replace("`", "``")
        var_names = ["@`_%s_%d`" % (escaped_var, i) for i in range(nargs)]
    return call_name, var_names
logger = logging.getLogger(__package__)
if typing.TYPE_CHECKING:
    from asyncmy.connection import Connection


def _already_resolved(obj):
    """Iterator that finishes immediately with ``obj`` as the await result."""
    return obj
    yield  # noqa: unreachable - makes this a generator function

@cython.freelist(64)
cdef class Cursor:
    """
    This is the object used to interact with the database.

    Do not create an instance of a Cursor yourself. Call
    connections.Connection.cursor().

    See `Cursor <https://www.python.org/dev/peps/pep-0249/#cursor-objects>`_ in
    the specification.
    """

    #: Max statement size which :meth:`executemany` generates.
    #:
    #: Max size of allowed statement is max_allowed_packet - packet_header_size.
    #: Default value of max_allowed_packet is 1048576.
    cdef:
        public int max_stmt_length, rownumber, arraysize, _echo
        public object rowcount  # may hold 2**64-1 for unbuffered cursors
        public tuple description
        public connection, _loop, _executed, _result, _rows
        public unsigned long long lastrowid
        public object _query_callback
        # Set while a batch operation reports as a whole, so the individual
        # execute() calls it delegates to stay silent.
        int _in_batch

    def __init__(self, connection: "Connection", echo: bool = False, query_callback=None):
        self.max_stmt_length = 1024000
        self.connection = connection
        self.description = None
        self.rownumber = 0
        self.rowcount = -1
        self.arraysize = 1
        self._executed = None
        self._result = None
        self._rows = None
        self._echo = echo
        self._query_callback = query_callback
        self._in_batch = 0
        self._loop = self.connection.loop

    cdef inline bint _observed(self):
        """True when a statement's duration is worth measuring."""
        return not self._in_batch and (self._echo or self._query_callback is not None)

    cdef _report(self, query, double start):
        """Emit the echo line and the query callback for one statement."""
        cdef double elapsed = round((time.time() - start) * 1000, 2)
        if self._echo:
            logger.info(f"[{elapsed}ms] {query}")
        if self._query_callback is not None:
            self._query_callback(self, query, elapsed)

    async def close(self):
        """
        Closing a cursor just exhausts all remaining data.
        """
        conn = self.connection
        if conn is None:
            return
        try:
            if self._needs_nextset():
                while await self.nextset():
                    pass
        finally:
            self.connection = None

    def __aiter__(self):
        return self

    def __await__(self):
        # aiomysql's Connection.cursor() is a coroutine, so code written
        # against it does `cur = await conn.cursor()`. Ours returns the cursor
        # directly; making it awaitable keeps both spellings working (#145).
        return _already_resolved(self)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if type(self) is Cursor and not self._needs_nextset():
            self.connection = None
        else:
            await self.close()

    async def __anext__(self):
        ret = await self.fetchone()
        if ret is not None:
            return ret
        else:
            raise StopAsyncIteration  # noqa

    cdef _get_db(self):
        if not self.connection:
            raise errors.ProgrammingError("Cursor closed")
        return self.connection

    cdef _check_executed(self):
        if not self._executed:
            raise errors.ProgrammingError("execute() first")

    cdef inline bint _needs_nextset(self):
        # Subclasses can override nextset(), including unbuffered cursors
        # whose unread rows must be drained before checking has_next.
        if type(self) is not Cursor:
            return True
        result = self._result
        return (
            result is not None
            and self.connection is not None
            and result is self.connection._result
            and result.has_next
        )

    cdef _set_result(self, result):
        self._result = result
        self.rowcount = result.affected_rows
        self.description = result.description
        self.lastrowid = result.insert_id
        self._rows = result.rows

    cdef inline bint _get_result_now(self, _ConnectionState conn):
        # Preserve asynchronous hooks for warning handling and subclasses.
        if type(self) is Cursor and not conn._result.warning_count:
            self._set_result(conn._result)
            return True
        return False

    cpdef _set_cached_rows(self, tuple rows, tuple description):
        self._result = None
        self._rows = rows
        self.description = description
        self.rowcount = len(rows)
        self.rownumber = 0
        self.lastrowid = 0

    cpdef _set_cached_dict_rows(self, list rows, tuple description, list fields):
        self._result = None
        self._rows = rows
        self.description = description
        self._fields = fields
        self.rowcount = len(rows)
        self.rownumber = 0
        self.lastrowid = 0

    cpdef _conv_row(self, row):
        return row

    def setinputsizes(self, *args):
        """Does nothing, required by DB API."""

    def setoutputsizes(self, *args):
        """Does nothing, required by DB API."""

    async def _nextset(self, unbuffered=False):
        """Get the next query set."""
        conn = self._get_db()
        current_result = self._result
        if current_result is None or current_result is not conn._result:
            return None
        if unbuffered and current_result.unbuffered_active:
            # The EOF packet carries has_next, so drain this result before
            # deciding whether there is another one (including during close).
            await current_result._finish_unbuffered_query()
        if not current_result.has_next:
            return None
        self._result = None
        self._clear_result()
        await conn.next_result(unbuffered=unbuffered)
        await self._do_get_result()
        return True

    async def nextset(self):
        return await self._nextset(False)

    cdef _ensure_bytes(self, x, encoding=None):
        if isinstance(x, str):
            x = x.encode(encoding)
        elif isinstance(x, (tuple, list)):
            x = type(x)(self._ensure_bytes(v, encoding=encoding) for v in x)
        return x

    def _escape_args(self, args, conn):
        cdef Py_ssize_t n, i
        cdef tuple out
        cdef object arg, escaped
        cdef bint fast_esc
        if type(args) is tuple or type(args) is list:
            n = len(args)
            out = PyTuple_New(n)
            fast_esc = (
                isinstance(conn, _ConnectionState)
                and (<_ConnectionState> conn)._default_encoders
                and conn._encoders == _DEFAULT_ENCODERS
                and not ((<_ConnectionState> conn).server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES)
                and (<_ConnectionState> conn)._encoding not in ("sjis", "ujis")
            )
            if fast_esc:
                for i in range(n):
                    arg = args[i]
                    if type(arg) is int:
                        escaped = str(arg)
                    elif type(arg) is str:
                        escaped = "'" + _escape_string(arg) + "'"
                    elif arg is None:
                        escaped = "NULL"
                    elif type(arg) is bool:
                        escaped = "1" if arg else "0"
                    else:
                        escaped = conn.literal(arg)
                    Py_INCREF(escaped)
                    PyTuple_SET_ITEM(out, i, escaped)
                return out
            for i in range(n):
                escaped = conn.literal(args[i])
                Py_INCREF(escaped)
                PyTuple_SET_ITEM(out, i, escaped)
            return out
        elif isinstance(args, (tuple, list)):
            return tuple(conn.literal(arg) for arg in args)
        elif isinstance(args, dict):
            return {key: conn.literal(val) for (key, val) in args.items()}
        else:
            # If it's not a dictionary let's try escaping it anyways.
            # Worst case it will throw a Value error
            return conn.escape(args)

    cpdef mogrify(self, query, args=None):
        """
        Returns the exact string that would be sent to the database by calling the
        execute() method.

        :param query: Query to mogrify.
        :type query: str

        :param args: Parameters used with query. (optional)
        :type args: tuple, list or dict

        :return: The query with argument binding applied.
        :rtype: str

        This method follows the extension to the DB API 2.0 followed by Psycopg.
        """
        conn = self._get_db()

        if args is not None:
            query = query % self._escape_args(args, conn)

        return query

    async def execute(self, query, args=None):
        """Execute a query.

        :param query: Query to execute.
        :type query: str

        :param args: Parameters used with query. (optional)
        :type args: tuple, list or dict

        :return: Number of affected rows.
        :rtype: int

        If args is a list or tuple, %s can be used as a placeholder in the query.
        If args is a dict, %(name)s can be used as a placeholder in the query.
        """
        cdef _ConnectionState conn
        if self._needs_nextset():
            while await self.nextset():
                pass

        conn = self._get_db()
        # Transparent binary-protocol path: when the connection has a
        # statement cache, positional pyformat queries run as server-side
        # prepared statements (no escaping, binary row decoding).
        if (
            args is not None
            and conn._stmt_cache_size > 0
            and type(query) is str
            and not isinstance(args, dict)
            and not isinstance(self, SSCursor)
        ):
            stmt_args = args if isinstance(args, (tuple, list)) else (args,)
            cache = conn._stmt_cache
            stmt = cache.get(query)
            if stmt is not None:
                if len(cache) > 1:
                    del cache[query]
                    cache[query] = stmt
                if stmt.parameter_count != len(stmt_args):
                    stmt = None
            else:
                stmt = await conn._acquire_cached_statement(query, len(stmt_args))
            if stmt is not None:
                observed = self._observed()
                if observed:
                    start = time.time()
                self._clear_result()
                ready = False
                if type(self) is Cursor:
                    ready = await stmt._execute_cursor(stmt_args, self)
                else:
                    await stmt.execute(stmt_args)
                self._executed = query
                if not ready and not self._get_result_now(conn):
                    await self._do_get_result()
                if observed:
                    self._report(query, start)
                return self.rowcount

        query = self.mogrify(query, args)
        if type(self) is Cursor and _class_method_is(self, "_query", _original_cursor_query):
            observed = self._observed()
            if observed:
                start = time.time()
            self._clear_result()
            ready = await conn._execute_text_cursor(query, self, False)
            self._executed = query
            if not ready and not self._get_result_now(conn):
                await self._do_get_result()
            if observed:
                self._report(query, start)
            return self.rowcount

        if (
            type(self) is DictCursor
            and self.dict_type is dict
            and DictCursor._query is _original_cursor_query
            and DictCursor._do_get_result is _original_dict_do_get_result
            and DictCursor._conv_row is _original_dict_conv_row
            and "_query" not in self.__dict__
            and "_do_get_result" not in self.__dict__
            and "_conv_row" not in self.__dict__
        ):
            observed = self._observed()
            if observed:
                start = time.time()
            self._clear_result()
            ready = await conn._execute_text_cursor(query, self, True)
            self._executed = query
            if not ready:
                await self._do_get_result()
            if observed:
                self._report(query, start)
            return self.rowcount

        if self._observed():
            start = time.time()
            result = await self._query(query)
            self._executed = query
            self._report(query, start)
        else:
            result = await self._query(query)
            self._executed = query
        return result

    async def executemany(self, query: str, args):
        """Run several data against one query.

        :param query: Query to execute.
        :type query: str

        :param args: Sequence of sequences or mappings. It is used as parameter.
        :type args: tuple or list

        :return: Number of rows affected, if any.
        :rtype: int or None

        This method improves performance on multiple-row INSERT and
        REPLACE. Otherwise it is equivalent to looping over args with
        execute().
        """
        if not args:
            return
        if self._echo:
            logger.info("CALL %s", query)
            logger.info("%r", args)
        if self._query_callback is None:
            return await self._executemany(query, args)
        # Report the batch as one statement: the paths below may issue a
        # single bulk round-trip or loop over execute(), and the caller
        # cares about the executemany() they wrote either way.
        start = time.time()
        self._in_batch += 1
        try:
            result = await self._executemany(query, args)
        finally:
            self._in_batch -= 1
        # Reported after the fact, like echo: a statement that raised is not
        # reported, and a callback that raises cannot mask the database error.
        self._query_callback(self, query, round((time.time() - start) * 1000, 2))
        return result

    async def _executemany(self, query: str, args):
        conn = self._get_db()
        # MariaDB fast path: one COM_STMT_BULK_EXECUTE round-trip binds every
        # row in binary form. Falls back to the batched text protocol when
        # the server/query/rows are not bulk-compatible.
        if (
            conn._bulk_supported
            and conn._stmt_cache_size > 0
            and type(query) is str
            and isinstance(args[0], (tuple, list))
        ):
            stmt = await conn._acquire_cached_statement(query, len(args[0]))
            if stmt is not None:
                try:
                    result = await stmt.execute_bulk(args)
                except ValueError:
                    # not bulk-compatible (raised before any I/O):
                    # use the batched text protocol below
                    pass
                else:
                    self._executed = query
                    await self._do_get_result()
                    return self.rowcount

        m = RE_INSERT_VALUES.match(query)
        if m:
            q_prefix: str = m.group(1) % ()
            q_values = m.group(2).rstrip()
            q_postfix = m.group(3) or ""
            if q_values[0] != "(" or q_values[-1] != ")":
                raise errors.ProgrammingError("Query values error")
            return await self._do_execute_many(
                q_prefix,
                q_values,
                q_postfix,
                args,
                self.max_stmt_length,
                self._get_db()._encoding,
            )
        rows = 0
        for arg in args:
            await self.execute(query, arg)
            rows += self.rowcount
        self.rowcount = rows
        return self.rowcount

    async def _do_execute_many(self, prefix, values, postfix, args, max_stmt_length, encoding):
        conn = self._get_db()
        escape = self._escape_args

        # Pre-encode prefix and postfix once
        if isinstance(prefix, str):
            prefix = prefix.encode(encoding)
        if isinstance(postfix, str):
            postfix = postfix.encode(encoding)

        # C-level batch serializer for standard positional (%s) templates.
        if (
            isinstance(conn, _ConnectionState)
            and (<_ConnectionState> conn)._default_encoders
            and conn._encoders == _DEFAULT_ENCODERS
            and isinstance(values, str)
            and type(self)._escape_args is _original_escape_args
        ):
            batches = _format_executemany_batches(
                prefix,
                values,
                postfix,
                args,
                max_stmt_length,
                encoding,
                bool((<_ConnectionState> conn).server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES),
            )
            if batches is not None:
                if not batches:
                    return 0
                rows = 0
                for sql in batches:
                    rows += await self.execute(sql)
                self.rowcount = rows
                return rows

        # Process and encode all values upfront
        # This avoids repeated isinstance() checks and encoding in the loop
        encoded_values = []
        for arg in args:
            v = values % escape(arg, conn)
            if isinstance(v, str):
                v = v.encode(encoding)
            encoded_values.append(v)

        if not encoded_values:
            return 0

        rows = 0
        batch_parts = [prefix, encoded_values[0]]
        current_length = len(prefix) + len(encoded_values[0])

        # Build batches using list accumulation + join (faster than bytearray +=)
        for v in encoded_values[1:]:
            # Check if adding this value would exceed max statement length
            if current_length + len(v) + len(postfix) + 1 > max_stmt_length:
                # Execute current batch
                sql = b''.join(batch_parts) + postfix
                rows += await self.execute(sql)
                # Start new batch
                batch_parts = [prefix, v]
                current_length = len(prefix) + len(v)
            else:
                # Add to current batch
                batch_parts.append(b",")
                batch_parts.append(v)
                current_length += 1 + len(v)

        # Execute final batch
        sql = b''.join(batch_parts) + postfix
        rows += await self.execute(sql)

        self.rowcount = rows
        return rows

    async def callproc(self, procname, args=()):
        """Execute stored procedure procname with args.

        :param procname: Name of procedure to execute on server.
        :type procname: str

        :param args: Sequence of parameters to use with procedure.
        :type args: tuple or list

        Returns the original args.

        Compatibility warning: PEP-249 specifies that any modified
        parameters must be returned. This is currently impossible
        as they are only available by storing them in a server
        variable and then retrieved by a query. Since stored
        procedures return zero or more result sets, there is no
        reliable way to get at OUT or INOUT parameters via callproc.
        The server variables are named @_procname_n, where procname
        is the parameter above and n is the position of the parameter
        (from zero). Once all result sets generated by the procedure
        have been fetched, you can issue a SELECT @_procname_0, ...
        query using .execute() to get any OUT or INOUT values.

        Compatibility warning: The act of calling a stored procedure
        itself creates an empty result set. This appears after any
        result sets generated by the procedure. This is non-standard
        behavior with respect to the DB-API. Be sure to use nextset()
        to advance through all result sets; otherwise you may get
        disconnected.
        """
        conn = self._get_db()
        if self._echo:
            logger.info("CALL %s", procname)
            logger.info("%r", args)
        if self._query_callback is None:
            return await self._callproc(conn, procname, args)
        start = time.time()
        self._in_batch += 1
        try:
            result = await self._callproc(conn, procname, args)
        finally:
            self._in_batch -= 1
        self._query_callback(self, procname, round((time.time() - start) * 1000, 2))
        return result

    async def _callproc(self, conn, procname, args):
        call_name, var_names = _format_callproc_names(procname, len(args))
        if args:
            await self._query(
                "SET %s"
                % ",".join(
                    "%s=%s" % (var_name, conn.escape(arg))
                    for var_name, arg in zip(var_names, args)
                )
            )
            await self.nextset()

        q = "CALL %s(%s)" % (call_name, ",".join(var_names))
        await self._query(q)
        self._executed = q
        return args

    async def fetchone(self):
        """Fetch the next row."""
        self._check_executed()
        if self._rows is None or self.rownumber >= len(self._rows):
            return None
        result = self._rows[self.rownumber]
        self.rownumber += 1
        return result

    async def fetchmany(self, size=None):
        """Fetch several rows."""
        self._check_executed()
        if self._rows is None:
            return []
        end = self.rownumber + (size or self.arraysize)
        result = self._rows[self.rownumber: end]
        self.rownumber = min(end, len(self._rows))
        return result

    async def fetchall(self):
        """Fetch all the rows."""
        self._check_executed()
        if self._rows is None:
            return []
        if self.rownumber:
            result = self._rows[self.rownumber:]
        else:
            result = self._rows
        self.rownumber = len(self._rows)
        return result

    def scroll(self, value, mode="relative"):
        self._check_executed()
        if mode == "relative":
            r = self.rownumber + value
        elif mode == "absolute":
            r = value
        else:
            raise errors.ProgrammingError("unknown scroll mode %s" % mode)

        if not (0 <= r < len(self._rows)):
            raise IndexError("out of range")
        self.rownumber = r

    async def _query(self, q):
        conn = self._get_db()
        self._clear_result()
        await conn.query(q)
        if not self._get_result_now(conn):
            await self._do_get_result()
        return self.rowcount

    cpdef _clear_result(self):
        self.rownumber = 0
        self._result = None
        self.rowcount = 0
        self.description = None
        self.lastrowid = 0
        self._rows = None

    async def _do_get_result(self):
        conn = self._get_db()
        result = conn._result
        self._set_result(result)
        if result.warning_count > 0:
            await self._show_warnings(conn)

    async def _show_warnings(self, conn: "Connection"):
        if self._result and self._result.has_next:
            return
        ws = await conn.show_warnings()
        if ws is None:
            return
        for w in ws:
            msg = w[-1]
            logger.warning(msg)

    Warning = errors.Warning
    Error = errors.Error
    InterfaceError = errors.InterfaceError
    DatabaseError = errors.DatabaseError
    DataError = errors.DataError
    OperationalError = errors.OperationalError
    IntegrityError = errors.IntegrityError
    InternalError = errors.InternalError
    ProgrammingError = errors.ProgrammingError
    NotSupportedError = errors.NotSupportedError

cdef object _original_escape_args = Cursor._escape_args
cdef object _original_cursor_query = Cursor._query


cdef list _rows_to_dicts(rows, list fields):
    """C-level construction of dict rows for the common dict_type=dict case."""
    cdef:
        Py_ssize_t nrows = len(rows)
        Py_ssize_t nf = len(fields)
        Py_ssize_t i, j
        list out = PyList_New(nrows)
        dict d
        object row
        tuple trow
        bint is_tuple = type(rows) is tuple
    for i in range(nrows):
        if is_tuple:
            row = <object> PyTuple_GET_ITEM(rows, i)
        else:
            row = <object> PyList_GET_ITEM(rows, i)
        d = asyncmy_dict_new_presized(nf)
        if type(row) is tuple:
            trow = <tuple> row
            for j in range(nf):
                PyDict_SetItem(
                    d,
                    <object> PyList_GET_ITEM(fields, j),
                    <object> PyTuple_GET_ITEM(trow, j),
                )
        else:
            for j in range(nf):
                PyDict_SetItem(d, <object> PyList_GET_ITEM(fields, j), row[j])
        Py_INCREF(d)
        PyList_SET_ITEM(out, i, d)
    return out


cdef dict _row_to_dict(object row, list fields):
    cdef:
        Py_ssize_t nf = len(fields), j
        dict d = asyncmy_dict_new_presized(nf)
        tuple trow
    if type(row) is tuple:
        trow = <tuple> row
        for j in range(nf):
            PyDict_SetItem(
                d,
                <object> PyList_GET_ITEM(fields, j),
                <object> PyTuple_GET_ITEM(trow, j),
            )
    else:
        for j in range(nf):
            PyDict_SetItem(d, <object> PyList_GET_ITEM(fields, j), row[j])
    return d


class DictCursorMixin:
    # You can override this to use OrderedDict or other dict-like types.
    dict_type = dict

    async def _do_get_result(self):
        await super(DictCursorMixin, self)._do_get_result()
        result = self._result
        if self.dict_type is dict and result._dict_rows is not None:
            self._fields = result._dict_fields
            self._rows = result._dict_rows
            return
        fields = []
        if self.description:
            for f in result.fields:
                name = f.name
                if name in fields:
                    name = f.table_name + "." + name
                fields.append(name)
            self._fields = fields

        if fields and self._rows:
            if self.dict_type is dict:
                self._rows = _rows_to_dicts(self._rows, fields)
            else:
                self._rows = [self._conv_row(r) for r in self._rows]

    def _conv_row(self, row):
        if row is None:
            return None
        if self.dict_type is dict:
            return _row_to_dict(row, self._fields)
        return self.dict_type(zip(self._fields, row))

class DictCursor(DictCursorMixin, Cursor):
    """A cursor which returns results as a dictionary"""

cdef class SSCursor(Cursor):
    """
    Unbuffered Cursor, mainly useful for queries that return a lot of data,
    or for connections to remote servers over a slow network.

    Instead of copying every row of data into a buffer, this will fetch
    rows as needed. The upside of this is the client uses much less memory,
    and rows are returned much faster when traveling over a slow network
    or if the result set is very big.

    There are limitations, though. The MySQL protocol doesn't support
    returning the total number of rows, so the only way to tell how many rows
    there are is to iterate over every row returned. Also, it currently isn't
    possible to scroll backwards, as only the current row is held in memory.
    """

    cpdef _conv_row(self, row):
        return row

    async def close(self):
        conn = self.connection
        if conn is None:
            return

        try:
            while await self.nextset():
                pass
        finally:
            self.connection = None

    async def _query(self, q):
        conn = self._get_db()
        self._clear_result()
        await conn.query(q, unbuffered=True)
        await self._do_get_result()
        return self.rowcount

    async def nextset(self):
        return await self._nextset(unbuffered=True)

    async def read_next(self):
        """Read next row."""
        return self._conv_row(await self._result._read_rowdata_packet_unbuffered())

    async def fetchone(self):
        """Fetch next row."""
        self._check_executed()
        row = await self.read_next()
        if row is None:
            return None
        self.rownumber += 1
        return row

    async def fetchall(self):
        """
        Fetch all, as per MySQLdb. Pretty useless for large queries, as
        it is buffered. See fetchall_unbuffered(), if you want an unbuffered
        generator version of this method.
        """
        cdef bint bulk = type(self) is SSCursor
        cdef bint bulk_dict = (
            type(self) is SSDictCursor
            and self.dict_type is dict
            and SSDictCursor.read_next is _original_ss_read_next
            and SSDictCursor._conv_row is _original_dict_conv_row
            and "read_next" not in self.__dict__
            and "_conv_row" not in self.__dict__
        )
        rows = []
        while True:
            row = await self.fetchone()
            if row is None:
                break
            rows.append(row)
            if bulk:
                pending = self._result._take_pending_rows()
                rows.extend(pending)
                self.rownumber += len(pending)
            elif bulk_dict:
                pending = self._result._take_pending_rows()
                if pending:
                    rows.extend(_rows_to_dicts(pending, self._fields))
                    self.rownumber += len(pending)
        return rows

    async def fetchmany(self, size=None):
        """Fetch many."""
        self._check_executed()
        if size is None:
            size = self.arraysize
        size = operator.index(size)

        rows = []
        if type(self) is SSCursor and size > 1:
            while len(rows) < size:
                row = await self.read_next()
                if row is None:
                    break
                rows.append(row)
                self.rownumber += 1
                pending = self._result._take_pending_rows(size - len(rows))
                rows.extend(pending)
                self.rownumber += len(pending)
            return rows

        if (
            type(self) is SSDictCursor
            and size > 1
            and self.dict_type is dict
            and SSDictCursor.read_next is _original_ss_read_next
            and SSDictCursor._conv_row is _original_dict_conv_row
            and "read_next" not in self.__dict__
            and "_conv_row" not in self.__dict__
        ):
            while len(rows) < size:
                row = await self.read_next()
                if row is None:
                    break
                rows.append(row)
                self.rownumber += 1
                pending = self._result._take_pending_rows(size - len(rows))
                if pending:
                    rows.extend(_rows_to_dicts(pending, self._fields))
                    self.rownumber += len(pending)
            return rows

        # Subclasses may override read_next() or _conv_row(). Keep invoking
        # those hooks once per row, including custom dictionary cursors.
        for i in range(size):
            row = await self.read_next()
            if row is None:
                break
            rows.append(row)
            self.rownumber += 1
        return rows

    async def scroll(self, value, mode="relative"):
        self._check_executed()

        if mode == "relative":
            if value < 0:
                raise errors.NotSupportedError("Backwards scrolling not supported by this cursor")

            for _ in range(value):
                await self.read_next()
            self.rownumber += value
        elif mode == "absolute":
            if value < self.rownumber:
                raise errors.NotSupportedError("Backwards scrolling not supported by this cursor")

            end = value - self.rownumber
            for _ in range(end):
                await self.read_next()
            self.rownumber = value
        else:
            raise errors.ProgrammingError("unknown scroll mode %s" % mode)

class SSDictCursor(DictCursorMixin, SSCursor):
    """An unbuffered cursor, which returns results as a dictionary"""


cdef object _original_ss_read_next = SSCursor.read_next
cdef object _original_dict_conv_row = DictCursorMixin._conv_row
cdef object _original_dict_do_get_result = DictCursorMixin._do_get_result
