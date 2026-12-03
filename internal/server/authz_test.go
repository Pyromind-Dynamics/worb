package server

import "testing"

func TestSQLConsoleAllowed(t *testing.T) {
	cases := []struct {
		name     string
		enforced bool
		legacy   bool
		flag     bool
		want     bool
	}{
		{"default off", false, false, false, false},
		{"explicit flag", false, false, true, true},
		{"legacy local mode", false, true, false, true},
		{"legacy cannot open enforced mode", true, true, true, false},
		{"flag cannot open enforced mode", true, false, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqlConsoleAllowed(tc.enforced, tc.legacy, tc.flag); got != tc.want {
				t.Fatalf("sqlConsoleAllowed(%v,%v,%v)=%v want %v",
					tc.enforced, tc.legacy, tc.flag, got, tc.want)
			}
		})
	}
}

func TestSQLConsoleFlagParsing(t *testing.T) {
	t.Setenv("WORB_ENABLE_SQL_CONSOLE", " TRUE ")
	if !sqlConsoleFlag() {
		t.Fatal("TRUE with whitespace must enable the flag")
	}
	t.Setenv("WORB_ENABLE_SQL_CONSOLE", "false")
	if sqlConsoleFlag() {
		t.Fatal("false must not enable the flag")
	}
}

func TestReadOnlyQueryAllowsPlainSelect(t *testing.T) {
	for _, query := range []string{
		"SELECT * FROM projects",
		"EXPLAIN SELECT 1",
		"WITH x AS (SELECT 1) SELECT * FROM x",
		"SELECT 1 -- DELETE FROM runs is only a comment",
	} {
		if !isReadOnlyQuery(query) {
			t.Fatalf("expected read-only: %s", query)
		}
	}
}

func TestReadOnlyQueryBlocksSideEffects(t *testing.T) {
	for _, query := range []string{
		"SELECT * INTO OUTFILE '/tmp/x'",
		"SELECT * INTO DUMPFILE '/tmp/x'",
		"SELECT * FROM runs FOR UPDATE",
		"SELECT * FROM runs FOR SHARE",
		"WITH x AS (SELECT 1) DELETE FROM runs",
		"SELECT 1; SELECT 2",
		"UPDATE runs SET state = 'x'",
		// 换行、Tab、注释都可以作为 SQL 词间隔，不能绕过。
		"SELECT 1 INTO\nOUTFILE '/tmp/x'",
		"SELECT 1 INTO/**/OUTFILE '/tmp/x'",
		"SELECT 1 INTO\tDUMPFILE '/tmp/x'",
		// MySQL 中 --2 不是注释，而是两次负号。
		"SELECT 1--2 INTO OUTFILE '/tmp/x'",
		"SELECT 1--2 INTO/**/OUTFILE '/tmp/x'",
		"WITH x AS (SELECT 1)\nDELETE FROM runs",
		"WITH x AS (SELECT 1)/**/DELETE FROM runs",
		// SQL 允许 ) 直接作为分隔符，不需要空白。
		"WITH x AS (SELECT 1)DELETE FROM runs",
		"WITH x AS (SELECT 1)UPDATE runs SET state = 'x'",
		"WITH x AS (SELECT 1)INSERT INTO runs(name) VALUES('x')",
		"WITH x AS (SELECT 1)REPLACE INTO runs(name) VALUES('x')",
		"SELECT * FROM runs FOR\nUPDATE",
		"SELECT * FROM runs LOCK IN\nSHARE MODE",
		// EXPLAIN ANALYZE executes the statement on MySQL.
		"EXPLAIN ANALYZE DELETE FROM runs",
		"explain analyze update runs set state = 'x'",
		// MySQL 可执行注释会被当作 SQL 执行，不能当普通注释剥掉。
		"WITH x AS (SELECT 1) /*!50000DELETE*/ FROM runs",
		"SELECT 1 /*!50000 INTO OUTFILE '/tmp/x' */",
		// 文件读取函数会绕过“只读”边界；函数名可紧贴任意标点。
		"SELECT LOAD_FILE('/etc/passwd')",
		"SELECT 1,LOAD_FILE('/etc/passwd')",
		"SELECT (LOAD_FILE('/etc/passwd'))",
		"SELECT 1+LOAD_FILE('/etc/passwd')",
		"SELECT * FROM read_csv_auto('/etc/passwd')",
	} {
		if isReadOnlyQuery(query) {
			t.Fatalf("expected rejection: %q", query)
		}
	}
}
