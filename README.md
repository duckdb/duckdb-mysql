# DuckDB MySQL extension

The MySQL extension allows DuckDB to directly read and write data from a MySQL database instance. The data can be queried directly from the underlying MySQL database. Data can be loaded from MySQL tables into DuckDB tables, or vice versa.

## Reading Data from MySQL


To make a MySQL database accessible to DuckDB use the `ATTACH` command:

```sql
ATTACH 'host=localhost user=root port=0 database=mysqlscanner' AS mysqlscanner (TYPE mysql_scanner);
USE mysqlscanner;
```

The connection string determines the parameters for how to connect to MySQL as a set of `key=value` pairs. Any options not provided are read from the corresponding environment variables if set, and otherwise replaced by their default values, as per the table below.

| Setting         |                          Description                           | Environment Variable    |   Default    |
|-----------------|----------------------------------------------------------------|-------------------------|--------------|
| host            | Name of host to connect to                                     | `MYSQL_HOST`            | localhost    |
| user            | MySQL user name                                                | `MYSQL_USER`            | current_user |
| password        | MySQL password                                                 | `MYSQL_PWD`             |              |
| database        | Database name                                                  | `MYSQL_DATABASE`        | NULL         |
| port            | Port number                                                    | `MYSQL_TCP_PORT`        | 0            |
| socket          | Unix socket file name                                          | `MYSQL_UNIX_PORT`       | NULL         |
| compress        | Compress MySQL packet                                          | `MYSQL_COMPRESS`        | 1            |
| connect_timeout | Timeout in seconds for connecting to the MySQL server          | `MYSQL_CONNECT_TIMEOUT` | 0 (no limit) |


The tables in the file can be read as if they were normal DuckDB tables, but the underlying data is read directly from MySQL at query time.

```sql
D SHOW TABLES;
┌───────────────────────────────────────┐
│                 name                  │
│                varchar                │
├───────────────────────────────────────┤
│ signed_integers                       │
└───────────────────────────────────────┘
D SELECT * FROM signed_integers;
┌──────┬────────┬──────────┬─────────────┬──────────────────────┐
│  t   │   s    │    m     │      i      │          b           │
│ int8 │ int16  │  int32   │    int32    │        int64         │
├──────┼────────┼──────────┼─────────────┼──────────────────────┤
│ -128 │ -32768 │ -8388608 │ -2147483648 │ -9223372036854775808 │
│  127 │  32767 │  8388607 │  2147483647 │  9223372036854775807 │
│ NULL │   NULL │     NULL │        NULL │                 NULL │
└──────┴────────┴──────────┴─────────────┴──────────────────────┘
```

It might be desirable to create a copy of the MySQL databases in DuckDB to prevent the system from re-reading the tables from MySQL continuously, particularly for large tables.

Data can be copied over from MySQL to DuckDB using standard SQL, for example:

```sql
CREATE TABLE duckdb_table AS FROM mysqlscanner.mysql_table;
```

## Writing Data to MySQL

In addition to reading data from MySQL, create tables, ingest data into MySQL and make other modifications to a MySQL database using standard SQL queries.

This allows you to use DuckDB to, for example, export data that is stored in a MySQL database to Parquet, or read data from a Parquet file into MySQL.

Below is a brief example of how to create a new table in MySQL and load data into it.

```sql
ATTACH 'host=localhost user=root port=0 database=mysqlscanner' AS mysql_db (TYPE mysql_scanner);
CREATE TABLE mysql_db.tbl(id INTEGER, name VARCHAR);
INSERT INTO mysql_db.tbl VALUES (42, 'DuckDB');
```
Many operations on MySQL tables are supported. All these operations directly modify the MySQL database, and the result of subsequent operations can then be read using MySQL.
Note that if modifications are not desired, `ATTACH` can be run with the `READ_ONLY` property which prevents making modifications to the underlying database. For example:

```sql
ATTACH 'host=localhost user=root port=0 database=mysqlscanner' AS mysql_db (TYPE mysql_scanner, READ_ONLY);
```

Below is a list of supported operations.

###### CREATE TABLE
```sql
CREATE TABLE mysql_db.tbl(id INTEGER, name VARCHAR);
```

###### INSERT INTO
```sql
INSERT INTO mysql_db.tbl VALUES (42, 'DuckDB');
```

###### SELECT
```sql
SELECT * FROM mysql_db.tbl;
┌───────┬─────────┐
│  id   │  name   │
│ int64 │ varchar │
├───────┼─────────┤
│    42 │ DuckDB  │
└───────┴─────────┘
```

###### COPY
```sql
COPY mysql_db.tbl TO 'data.parquet';
COPY mysql_db.tbl FROM 'data.parquet';
```

###### COPY FROM DATABASE
```sql
COPY FROM DATABASE mysql_db TO duckdb_db;
COPY FROM DATABASE duckdb_db TO mysql_db;
```

Objects that the target database cannot represent are skipped, and a warning is written to the DuckDB log for each of them. The `duckdb` shell prints the warnings, other clients can read them after `CALL enable_logging(level = 'warning')` with `FROM duckdb_logs()`.

|                    | MySQL to DuckDB                                                                        | DuckDB to MySQL                                                                                   |
|--------------------|----------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------|
| Schemas            | every attached MySQL database, except for the system ones, becomes a schema (use the `SCHEMA` option of `ATTACH` to choose them) | the `main` schema is copied to the database from the connection string, other schemas become MySQL databases; nested schemas are skipped |
| Tables             | copied                                                                                 | copied, types without a MySQL equivalent are stored as text                                       |
| Default values     | copied if DuckDB can evaluate them                                                     | constant values, `current_date` and `current_timestamp` are copied                                |
| Generated columns  | become regular columns with the computed values                                        | become regular columns with the computed values                                                   |
| Constraints        | `PRIMARY KEY`, `UNIQUE` (as an index) and `NOT NULL` are copied                        | copied, except for `CHECK` constraints that MySQL can evaluate differently                        |
| Collations         | not copied                                                                             | not copied, the tables get a binary collation so that strings are compared as in DuckDB           |
| Comments           | copied for tables and columns                                                          | copied for tables, columns and indexes                                                            |
| Views              | copied if DuckDB can bind them                                                         | copied if MySQL can use them                                                                      |
| Indexes            | copied, except for `FULLTEXT` and `SPATIAL` indexes, and expressions that DuckDB cannot bind or, in unique indexes, can evaluate differently | copied, except for expressions that MySQL does not support (MariaDB supports none) or, in unique indexes, can evaluate differently |
| Triggers           | skipped                                                                                | skipped                                                                                           |
| Other objects      | stored routines, events and MariaDB sequences are skipped, `AUTO_INCREMENT` and `ON UPDATE` are not copied | sequences, types and macros are skipped                                               |

Views that use objects of another attached database are skipped. The SQL of a view is translated, but a view can still return different results, e.g. the default collations of MySQL ignore the case of strings.

String columns that are part of a key get a limited length in MySQL (up to 768 characters), and only the start of long strings is indexed by other indexes.

The statement fails if the target already has an object with the same name, or if a row cannot be copied (e.g. an incomplete date such as `2026-01-00` in MySQL, or a `NaN` in DuckDB). Nothing is copied to DuckDB then. MySQL cannot roll back the creation of tables: no rows are copied, but the empty tables and views remain if the error is in a row.

Copying between two MySQL databases is not covered by the above.

###### UPDATE
```sql
UPDATE mysql_db.tbl SET name='Woohoo' WHERE id=42;
```

###### DELETE
```sql
DELETE FROM mysql_db.tbl WHERE id=42;
```

###### ALTER TABLE
```sql
ALTER TABLE mysql_db.tbl ADD COLUMN k INTEGER;
```

###### DROP TABLE
```sql
DROP TABLE mysql_db.tbl;
```

###### CREATE VIEW
```sql
CREATE VIEW mysql_db.v1 AS SELECT 42;
```

###### CREATE SCHEMA/DROP SCHEMA
```sql
CREATE SCHEMA mysql_db.s1;
CREATE TABLE mysql_db.s1.integers(i int);
INSERT INTO mysql_db.s1.integers VALUES (42);
SELECT * FROM mysql_db.s1.integers;
┌───────┐
│   i   │
│ int32 │
├───────┤
│    42 │
└───────┘
DROP SCHEMA mysql_db.s1;
```

###### Transactions
```sql
CREATE TABLE mysql_db.tmp(i INTEGER);
BEGIN;
INSERT INTO mysql_db.tmp VALUES (42);
SELECT * FROM mysql_db.tmp;
┌───────┐
│   i   │
│ int64 │
├───────┤
│    42 │
└───────┘
ROLLBACK;
SELECT * FROM mysql_db.tmp;
┌────────┐
│   i    │
│ int64  │
├────────┤
│ 0 rows │
└────────┘
```

> Note that DDL statements are not transactional in MySQL.

## Settings
|                name                |                          description                           | default |
|------------------------------------|----------------------------------------------------------------|---------|
| mysql_tinyint1_as_boolean          | Whether or not to convert TINYINT(1) columns to BOOLEAN        | true    |
| mysql_debug_show_queries           | DEBUG SETTING: print all queries sent to MySQL to stdout       | false   |
| mysql_bit1_as_boolean              | Whether or not to convert BIT(1) columns to BOOLEAN            | true    |
| mysql_session_time_zone            | Value to use as a session time zone for newly opened connections to MySQL server | ''    |
| mysql_time_as_time                 | Whether or not to convert MySQL's TIME columns to DuckDB's TIME | false  |
| mysql_incomplete_dates_as_nulls    | Whether to return DATEs with zero month or day as NULLs        | false   |
| mysql_enable_transactions          | Whether to run `START TRANSACTION`/`COMMIT`/`ROLLBACK` on MySQL connections | true   |
| mysql_pool_size                    | Maximum number of connections per MySQL catalog (default: )    | 4 <= cpu_count * 1.5 <= 32 |
| mysql_pool_wait_timeout_millis              | Timeout in milliseconds when waiting for a connection from the pool | 30000 |
| mysql_pool_acquire_mode            | How to acquire connections from the pool: 'force' (always connect, ignore pool limit), 'wait' (block until available), 'try' (fail immediately if unavailable) | "force" |
| mysql_pool_enable_thread_local_cache      | Enable thread-local connection caching for faster same-thread connection reuse | false |
| mysql_pool_connection_max_lifetime_millis  | Maximum age of a pooled connection in milliseconds since it was first opened. When exceeded, the connection is closed instead of being returned to the cache| 0: disabled |
| mysql_pool_connection_idle_timeout_millis | Maximum time in milliseconds a connection can sit idle in the cache before being closed | 60000 |
| mysql_pool_enable_reaper_thread    | Whether to run a dedicated thread that periodically scans the pool and removes expired connections | true |

## Schema Cache

To avoid having to continuously fetch schema data from MySQL, DuckDB keeps schema information - such as the names of tables, their columns, etc -  cached. If changes are made to the schema through a different connection to the MySQL instance, such as new columns being added to a table, the cached schema information might be outdated. In this case, the function `mysql_clear_cache` can be executed to clear the internal caches.

```sql
CALL mysql_clear_cache();
```

## Development

#### Dependencies

The package depends on `vcpkg`, and has several platform-specific dependencies that must be installed in order for compilation to succeed.

##### Submodules

The DuckDB submodule must be initialized prior to building.

```bash
git submodule init
git pull --recurse-submodules
```

##### vcpkg

`vcpkg` must be installed and configured for building. For more information, see [here](https://github.com/duckdb/extension-template/tree/main#managing-dependencies).

```bash
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
```

##### Ubuntu

```bash
sudo apt-get install -y ninja-build cmake build-essential make ccache curl zip unzip tar
sudo apt-get install -y pkg-config autoconf autoconf-archive
```

##### MacOS

```bash
brew install pkg-config ninja automake autoconf autoconf-archive libevent
```

## Building & Loading the Extension
To build, type:

```
make
```

To run, run the bundled `duckdb` shell:
```
 ./build/release/duckdb -unsigned
```

Then, load the MySQL extension like so:
```SQL
LOAD 'build/release/extension/mysql_scanner/mysql_scanner.duckdb_extension';
```

## Testing

Tests can be run with the following command:

```bash
make test
```

Note that most test will require to have a mysql server running to actually run. To run these tests, setup the mysql server
and set the environment variable `MYSQL_TEST_DATABASE_AVAILABLE=1`. 

## License

The source code in this repository is published under the [MIT license](https://github.com/duckdb/duckdb-mysql/blob/main/LICENSE).

The resulting binaries of this extension (that are [distributed on duckdb.org](https://duckdb.org/docs/stable/core_extensions/mysql))
contain the [MariaDB Connector/C](https://github.com/mariadb-corporation/mariadb-connector-c) (`libmariadb`) library
that is linked statically into the shared library of the extension. `libmariadb` source code is published under the [LGPL v2.1 license](https://opensource.org/license/lgpl-2-1).
Thus the binary shared library `mysql_scanner.duckdb_extension` is also published under the LGPL v2.1 license.
