sysbench.cmdline.options = {
    table_size = {"Number of rows per table", 10000},
}

function prepare()
    local drv = sysbench.sql.driver()
    local con = drv:connect()
    math.randomseed(0)

    print("Creating table 't1'")
    con:query([[
CREATE TABLE t1 (
    id INT PRIMARY KEY,
    c0 INT
);]])
    print(string.format("Inserting %d records into 't1'", sysbench.opt.table_size))
    con:bulk_insert_init("INSERT INTO t1 VALUES")
    for i = 1, sysbench.opt.table_size do
        row_values = "(" ..
        i .. "," ..                             -- id
        math.random(-2147483648, 2147483647) .. -- c0
        ")"
        con:bulk_insert_next(row_values)
    end
    con:bulk_insert_done()

    print("Creating table 't2'")
    con:query([[
CREATE TABLE t2 (
    id INT PRIMARY KEY,
    c0 INT
);]])
    print(string.format("Inserting %d records into 't2'", sysbench.opt.table_size))
    math.randomseed(0)
    con:bulk_insert_init("INSERT INTO t2 VALUES")
    for i = 1, sysbench.opt.table_size do
        row_values = "(" ..
        i .. "," ..                             -- id
        math.random(-2147483648, 2147483647) .. -- c0
        ")"
        con:bulk_insert_next(row_values)
    end
    con:bulk_insert_done()
end

function cleanup()
    local drv = sysbench.sql.driver()
    local con = drv:connect()

    print("Dropping table 't1'")
    con:query("DROP TABLE IF EXISTS t1")
    print("Dropping table 't2'")
    con:query("DROP TABLE IF EXISTS t2")
end

function thread_init()
    drv = sysbench.sql.driver()
    con = drv:connect()

    stmt = con:prepare('SELECT t1.id, t1.c0 FROM t1 WHERE t1.id IN (SELECT t2.id from t2 where t2.id > 100 and t2.id < 500)')
end

function thread_done()
    stmt:close()
    con:disconnect()
end

function event()
    stmt:execute()
end