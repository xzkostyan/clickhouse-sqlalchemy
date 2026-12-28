from datetime import datetime

from sqlalchemy import Column
from sqlalchemy.sql.ddl import CreateTable

from clickhouse_sqlalchemy import types, engines, Table
from tests.testcase import BaseTestCase, CompilationTestCase
from tests.util import with_native_and_http_sessions


class DateTime64CompilationTestCase(CompilationTestCase):
    table = Table(
        'test', CompilationTestCase.metadata(),
        Column('x', types.DateTime64, primary_key=True),
        engines.Memory()
    )

    def test_create_table(self):
        self.assertEqual(
            self.compile(CreateTable(self.table)),
            'CREATE TABLE test (x DateTime64(3)) ENGINE = Memory'
        )


class DateTime64CompilationTestCasePrecision(CompilationTestCase):
    table = Table(
        'test', CompilationTestCase.metadata(),
        Column('x', types.DateTime64(4), primary_key=True),
        engines.Memory()
    )

    def test_create_table_precision(self):
        self.assertEqual(
            self.compile(CreateTable(self.table)),
            'CREATE TABLE test (x DateTime64(4)) ENGINE = Memory'
        )


class DateTime64CompilationTestCaseTimezone(CompilationTestCase):
    table = Table(
        'test', CompilationTestCase.metadata(),
        Column(
            'x', types.DateTime64(4, 'Pacific/Honolulu'), primary_key=True,
        ),
        engines.Memory()
    )

    def test_create_table_precision(self):
        self.assertEqual(
            self.compile(CreateTable(self.table)),
            'CREATE TABLE test ('
            'x DateTime64(4, \'Pacific/Honolulu\')'
            ') ENGINE = Memory'
        )


@with_native_and_http_sessions
class DateTime64TestCase(BaseTestCase):
    required_server_version = (20, 1)
    table = Table(
        'test', BaseTestCase.metadata(),
        Column('x', types.DateTime64(6), primary_key=True),
        engines.Memory()
    )

    def test_insert_microseconds(self):
        dt = datetime(2025, 7, 2, 3, 16, 40, 768962)

        with self.create_table(self.table):
            self.session.execute(self.table.insert(), [{'x': dt}])
            self.assertEqual(self.session.query(self.table.c.x).scalar(), dt)
