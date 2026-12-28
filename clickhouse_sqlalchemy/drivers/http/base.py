from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.util import asbool

from ... import types
from ..base import ClickHouseDialect, ClickHouseExecutionContextBase
from . import connector


# Export connector version
VERSION = (0, 0, 2, None)


class ClickHouseExecutionContext(ClickHouseExecutionContextBase):
    def pre_exec(self):
        pass


class _DateTime64(types.DateTime64):
    def bind_processor(self, dialect):
        # The HTTP escaper otherwise formats all datetimes to whole seconds.
        def process(value):
            if isinstance(value, datetime):
                return value.strftime('%Y-%m-%d %H:%M:%S.%f')
            return value

        return process


class ClickHouseDialect_http(ClickHouseDialect):
    driver = 'http'
    colspecs = {**ClickHouseDialect.colspecs, types.DateTime64: _DateTime64}
    execution_ctx_cls = ClickHouseExecutionContext

    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls):
        return connector

    def create_connect_args(self, url):
        kwargs = {}
        protocol = url.query.get('protocol', 'http')
        port = url.port or 8123
        db_name = url.database or 'default'
        endpoint = url.query.get('endpoint', '')

        query = dict(url.query)
        self.engine_reflection = asbool(
            query.pop('engine_reflection', 'true')
        )
        url = url.set(query=query)

        kwargs.update(query)
        if kwargs.get('verify') and kwargs['verify'] in ('False', 'false'):
            kwargs['verify'] = False

        db_url = '%s://%s:%d/%s' % (protocol, url.host, port, endpoint)

        return (db_url, db_name, url.username, url.password), kwargs

    def _execute(self, connection, sql, scalar=False, **kwargs):
        if isinstance(sql, str):
            # Makes sure the query will go through the
            # `ClickHouseExecutionContext` logic.
            sql = sa.sql.elements.TextClause(sql)
        f = connection.scalar if scalar else connection.execute
        return f(sql, kwargs)


dialect = ClickHouseDialect_http
