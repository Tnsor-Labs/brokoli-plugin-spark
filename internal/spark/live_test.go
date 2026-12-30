package spark

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
)

// The live tests need the servers of scripts/spark.sh.
func liveConnection(t *testing.T, api string) action.Connection {
	t.Helper()
	address := os.Getenv("BROKOLI_TEST_" + strings.ToUpper(api))
	if address == "" {
		t.Skip("no " + api + ": see scripts/spark.sh")
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	return action.Connection{Host: "http://" + u.Hostname(), Port: port, Extra: map[string]any{"api": api}}
}

var attempts int

// attempt is a step that looks until it is done, each time in a new process as
// far as the step can tell.
type attempt struct {
	t      *testing.T
	req    *action.Request
	state  json.RawMessage
	out    bytes.Buffer
	waited []string
}

func newAttempt(t *testing.T, c action.Connection, config map[string]any) *attempt {
	t.Helper()
	config["conn_id"] = "spark"
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	attempts++
	key := fmt.Sprintf("%s:%d:%d", t.Name(), time.Now().UnixNano(), attempts)
	return &attempt{t: t, req: &action.Request{Config: raw, Connections: map[string]action.Connection{"spark": c}, Run: action.Run{NodeID: "node", Key: key, CanWait: true}}}
}

func (a *attempt) step() action.Step {
	a.t.Helper()
	step, err := Open(a.req, a.state)
	if err != nil {
		a.t.Fatal(err)
	}
	return step
}

func (a *attempt) look() (bool, error) {
	a.t.Helper()
	step, out := a.step(), action.NewOutput(&a.out)
	done, message, err := step.Look(a.t.Context(), out)
	_ = out.Flush()
	state, stateErr := json.Marshal(step.State())
	if stateErr != nil {
		a.t.Fatal(stateErr)
	}
	if a.state = state; message != "" {
		a.waited = append(a.waited, message)
	}
	return done, err
}

func (a *attempt) finish() error {
	a.t.Helper()
	for range 600 {
		if done, err := a.look(); done || err != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
	a.t.Fatalf("not done after two minutes: %q", a.waited)
	return nil
}

func (a *attempt) records() (rows []string, logs string) {
	for line := range strings.Lines(a.out.String()) {
		var l struct {
			Type, Message string
			Data          json.RawMessage
		}
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			a.t.Fatal(err)
		}
		if l.Type == "record" {
			rows = append(rows, string(l.Data))
		} else {
			logs += l.Message + "\n"
		}
	}
	return rows, logs
}

func examples(jar bool) string {
	if jar {
		return os.Getenv("BROKOLI_TEST_SPARK_EXAMPLES") + "/jars/" + "spark-examples_2.12-3.5.9.jar"
	}
	return os.Getenv("BROKOLI_TEST_SPARK_EXAMPLES") + "/src/main/python/pi.py"
}

func eachAPI(t *testing.T, test func(*testing.T, action.Connection)) {
	for _, api := range []string{kyuubiAPI, livyAPI} {
		t.Run(api, func(t *testing.T) { test(t, liveConnection(t, api)) })
	}
}

var local = map[string]any{"spark.master": "local"}

func TestLiveJob(t *testing.T) {
	eachAPI(t, func(t *testing.T, c action.Connection) {
		for name, config := range map[string]map[string]any{
			"jar":    {"file": examples(true), "entry_class": "org.apache.spark.examples.SparkPi", "args": []any{20}, "conf": local, "name": "Count [pi]"},
			"python": {"file": examples(false), "args": []any{"2"}, "conf": local},
		} {
			a := newAttempt(t, c, config)
			if err := a.finish(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			rows, logs := a.records()
			if len(rows) != 1 || !strings.Contains(rows[0], `"id":"`+uuid(a.req.Run.Key)+`"`) || !strings.Contains(logs, "submitted") || len(a.waited) == 0 {
				t.Errorf("%s: rows %q, waited %q, logs %s", name, rows, a.waited, logs)
			}
			if err := a.step().Stop(t.Context()); err != nil {
				t.Errorf("%s: to stop what has ended: %v", name, err)
			}
		}
	})
}

// The same attempt on another machine, which knows nothing of the first.
func TestLiveJobIsStartedOnce(t *testing.T) {
	eachAPI(t, func(t *testing.T, c action.Connection) {
		a := newAttempt(t, c, map[string]any{"file": examples(true), "entry_class": "org.apache.spark.examples.SparkPi", "args": []any{100000}, "conf": local})
		if _, err := a.look(); err != nil {
			t.Fatal(err)
		}
		server := a.step().(*jobStep).server
		first := waitUntilRunning(t, server, a)
		a.state = nil
		if done, err := a.look(); done || err != nil {
			t.Fatal(done, err)
		}
		if again, err := server.look(t.Context(), uuid(a.req.Run.Key)); err != nil || again.AppID != first.AppID || again.ended {
			t.Errorf("the application was %+v and is %+v, %v", first, again, err)
		}
		if err := a.step().Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		for range 100 {
			app, err := server.look(t.Context(), uuid(a.req.Run.Key))
			if err == errUnknown || err == nil && app.ended {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("it still runs after it was stopped")
	})
}

func waitUntilRunning(t *testing.T, s server, a *attempt) *application {
	t.Helper()
	for range 300 {
		app, err := s.look(t.Context(), uuid(a.req.Run.Key))
		if err != nil {
			t.Fatal(err)
		}
		if strings.EqualFold(app.State, "running") {
			return app
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("it does not run")
	return nil
}

func TestLiveJobThatFails(t *testing.T) {
	eachAPI(t, func(t *testing.T, c action.Connection) {
		for name, tc := range map[string]struct {
			config map[string]any
			want   string
		}{
			"exception": {map[string]any{"file": examples(true), "entry_class": "org.apache.spark.examples.SparkPi", "args": []any{"x"}, "conf": local}, `NumberFormatException: For input string: "x"`},
			"traceback": {map[string]any{"file": examples(false), "args": []any{"x"}, "conf": local}, "ValueError: invalid literal for int()"},
			"class":     {map[string]any{"file": examples(true), "entry_class": "org.example.Missing", "conf": local}, "Failed to load class org.example.Missing"},
		} {
			a := newAttempt(t, c, tc.config)
			if err := a.finish(); err == nil || !strings.Contains(err.Error(), tc.want) {
				_, logs := a.records()
				t.Errorf("%s: %v, want %s\n%s", name, err, tc.want, logs)
			}
		}
	})
}

func TestLiveSQL(t *testing.T) {
	a := newAttempt(t, liveConnection(t, kyuubiAPI), map[string]any{"conf": local, "sql": `
		CREATE TEMPORARY VIEW numbers AS SELECT id FROM range(12001); -- seen by the next one
		SELECT id, 9007199254740993 AS big, CAST(1.50 AS DECIMAL(5,2)) AS dec, 1.5D AS dbl, double('NaN') AS nan, true AS yes, 'it\'s; "é"' AS txt,
			date'2026-01-02' AS day, timestamp'2026-01-02 03:04:05.123456' AS at, null AS none, array(1,2) AS list, map('k', 1) AS pairs, struct(1 AS x, 'y' AS z) AS st
		FROM numbers ORDER BY id`})
	if err := a.finish(); err != nil {
		t.Fatal(err)
	}
	rows, _ := a.records()
	if len(rows) != 12001 {
		t.Fatalf("%d rows, want 12001", len(rows))
	}
	for i, row := range rows {
		if !strings.HasPrefix(row, fmt.Sprintf(`{"id":%d,`, i)) {
			t.Fatalf("row %d is %s", i, row)
		}
	}
	const want = `{"id":0,"big":9007199254740993,"dec":"1.50","dbl":1.5,"nan":"NaN","yes":true,"txt":"it's; \"é\"","day":"2026-01-02","at":"2026-01-02 03:04:05.123456","none":null,"list":[1,2],"pairs":{"k":1},"st":{"x":1,"z":"y"}}`
	if rows[0] != want {
		t.Errorf("the first row is\n%s\nwant\n%s", rows[0], want)
	}
	if left, err := a.step().(*sqlStep).sessions.named(t.Context(), a.step().(*sqlStep).session()); err != nil || len(left) != 0 {
		t.Errorf("sessions left open: %q, %v", left, err)
	}
}

func TestLiveSQLThatFails(t *testing.T) {
	c := liveConnection(t, kyuubiAPI)
	for sql, want := range map[string]string{
		"SELECT 1; SELECT * FROM missing_table":  "statement 2 of 2: [TABLE_OR_VIEW_NOT_FOUND]",
		"SELECT raise_error('boom')":             "boom",
		"SELECT X'00FF' AS bin":                  "select base64(bin) or hex(bin) in its place",
		"SELEC 1":                                "[PARSE_SYNTAX_ERROR]",
		"SELECT count(*) FROM parquet.`/no/way`": "PATH_NOT_FOUND",
	} {
		a := newAttempt(t, c, map[string]any{"conf": local, "sql": sql})
		err := a.finish()
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "\tat ") {
			t.Errorf("%s: %v, want %s", sql, err, want)
		}
		if rows, _ := a.records(); len(rows) != 0 {
			t.Errorf("%s: rows %q", sql, rows)
		}
		if err := a.step().Stop(t.Context()); err != nil {
			t.Error(err)
		}
	}
}

func TestLiveSQLIsStopped(t *testing.T) {
	c := liveConnection(t, kyuubiAPI)
	for name, forgets := range map[string]bool{"with its state": false, "without it": true} {
		a := newAttempt(t, c, map[string]any{"conf": local, "sql": "SELECT count(*) FROM range(1000000000000) WHERE hash(id) = 7"})
		for range 50 {
			if done, err := a.look(); done || err != nil {
				t.Fatal(name, done, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		s := a.step().(*sqlStep)
		if forgets {
			a.state = nil
		}
		if err := a.step().Stop(t.Context()); err != nil {
			t.Error(name, err)
		}
		if left, err := s.sessions.named(t.Context(), s.session()); err != nil || len(left) != 0 {
			t.Errorf("%s: sessions left open: %q, %v", name, left, err)
		}
		if !forgets {
			if _, err := a.look(); err == nil || !strings.Contains(err.Error(), "the session of the script is closed") {
				t.Errorf("a look at a session that is gone: %v", err)
			}
		}
	}
}
