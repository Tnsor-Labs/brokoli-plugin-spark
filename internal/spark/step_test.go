package spark

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
)

// fake answers as Kyuubi 1.13 and Livy 0.9 do, and can break a connection
// before or after it has done what was asked.
type fake struct {
	sync.Mutex
	url     string
	breaks  map[string]string // "POST batches": "before", "after", or the body of a 400
	batches map[string]string // id or name: state
	bodies  []map[string]any
	calls   []string
	pages   int
}

func newFake(t *testing.T) *fake {
	f := &fake{breaks: map[string]string{}, batches: map[string]string{}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	f.url = server.URL
	return f
}

func (f *fake) connection(api string) action.Connection {
	u, _ := url.Parse(f.url)
	port, _ := strconv.Atoi(u.Port())
	return action.Connection{Host: "http://" + u.Hostname(), Port: port, Extra: map[string]any{"api": api}}
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.Lock()
	defer f.Unlock()
	path := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/api/v1"), "/")
	what, _, _ := strings.Cut(path, "/")
	f.calls = append(f.calls, r.Method+" "+path)
	call := r.Method + " " + what
	if strings.HasSuffix(path, "rowset") {
		call = r.Method + " rowset"
	} else if strings.HasSuffix(path, "statement") {
		call = r.Method + " statement"
	}
	fault := f.breaks[call]
	if fault == "before" {
		panic(http.ErrAbortHandler)
	}
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	status, answer := http.StatusOK, any(map[string]any{"success": true})
	switch call {
	case "POST batches":
		f.bodies = append(f.bodies, body)
		id, _ := body["name"].(string)
		if conf := body["conf"].(map[string]any); conf["kyuubi.batch.id"] != nil {
			id = conf["kyuubi.batch.id"].(string)
		} else if f.batches[id] != "" {
			status, answer = http.StatusBadRequest, map[string]string{"msg": "Rejected, Reason: requirement failed: Duplicate session name: Some(" + id + ") for session 1"}
		}
		if f.batches[id] == "" {
			f.batches[id] = "RUNNING"
		}
	case "GET batches", "DELETE batches":
		id := strings.Split(path, "/")[1]
		if f.batches[id] == "" {
			status, answer = http.StatusNotFound, map[string]string{"message": "Invalid batchId: " + id}
		} else if r.Method == http.MethodDelete {
			f.batches[id] = "CANCELED"
		} else {
			answer = map[string]string{"state": f.batches[id], "appId": "application_1"}
		}
	case "GET sessions":
		answer = []any{}
	case "POST sessions":
		answer = map[string]string{"identifier": "s1"}
	case "POST statement":
		answer = map[string]string{"identifier": "o1"}
	case "GET operations":
		answer = map[string]any{"state": "FINISHED_STATE", "columns": []any{map[string]string{"columnName": "a", "dataType": "INT_TYPE"}}}
	case "GET rowset":
		if f.pages++; f.pages > 2 {
			answer = map[string]any{"rows": []any{}}
		} else {
			answer = map[string]any{"rows": []any{map[string]any{"fields": []any{map[string]any{"value": f.pages}}}}}
		}
	}
	if fault == "after" || fault == "page 2" && f.pages == 2 {
		panic(http.ErrAbortHandler)
	}
	if fault != "" && fault != "page 2" {
		status, answer = http.StatusBadRequest, map[string]string{"message": fault}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(answer)
}

// fault sets what goes wrong with a call, or with "" that nothing does.
func (f *fake) fault(call, what string) {
	f.Lock()
	defer f.Unlock()
	f.breaks[call] = what
}

func (f *fake) state(id, state string) {
	f.Lock()
	defer f.Unlock()
	f.batches[id] = state
}

func (f *fake) count(call string) (n int) {
	f.Lock()
	defer f.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, call) {
			n++
		}
	}
	return n
}

func jarConfig() map[string]any {
	return map[string]any{"file": "s3://jars/a.jar", "entry_class": "A", "name": "Nightly", "args": []any{1, "b"},
		"jars": []any{"x.jar", "y.jar"}, "files": []any{"f"}, "conf": map[string]any{"spark.executor.cores": 2}, "timeout": 60}
}

func eachFake(t *testing.T, test func(t *testing.T, f *fake, a *attempt, id string)) {
	for _, api := range []string{kyuubiAPI, livyAPI} {
		t.Run(api, func(t *testing.T) {
			f := newFake(t)
			a := newAttempt(t, f.connection(api), jarConfig())
			id := uuid(a.req.Run.Key)
			if api == livyAPI {
				id = "brokoli-" + id
			}
			test(t, f, a, id)
		})
	}
}

// The answer to a submission is lost. The application runs, and is not started
// again.
func TestALostAnswerStartsNothingTwice(t *testing.T) {
	for _, when := range []string{"before", "after"} {
		eachFake(t, func(t *testing.T, f *fake, a *attempt, id string) {
			f.fault("POST batches", when)
			for range 2 {
				if done, err := a.look(); done || err != nil {
					t.Fatalf("%s: %v, %v", when, done, err)
				}
			}
			if !strings.Contains(a.waited[0], "does not answer") {
				t.Errorf("it waits for %q", a.waited[0])
			}
			f.fault("POST batches", "")
			if done, err := a.look(); done || err != nil {
				t.Fatalf("%s: %v, %v", when, done, err)
			}
			if len(f.batches) != 1 || f.batches[id] == "" {
				t.Errorf("%s: %d applications: %v", when, len(f.batches), f.batches)
			}
			f.fault("GET batches", "before") // the server is away for a while
			if done, err := a.look(); done || err != nil {
				t.Fatalf("%s: %v, %v", when, done, err)
			}
			f.fault("GET batches", "")
			f.state(id, map[bool]string{true: "success", false: "FINISHED"}[strings.HasPrefix(id, "brokoli-")])
			if done, err := a.look(); !done || err != nil {
				t.Fatalf("%s: %v, %v", when, done, err)
			}
			if rows, _ := a.records(); len(rows) != 1 || !strings.Contains(rows[0], `"app_id":"application_1","name":"Nightly"`) {
				t.Errorf("rows %q", rows)
			}
		})
	}
}

func TestAJobThatCannotStart(t *testing.T) {
	eachFake(t, func(t *testing.T, f *fake, a *attempt, id string) {
		f.fault("POST batches", "org.a.B: no")
		if _, err := a.look(); err == nil || !strings.Contains(err.Error(), "does not take the application: HTTP 400: org.a.B: no") {
			t.Errorf("a refusal is %v", err)
		}
		c := a.req.Connections["spark"]
		c.Port = 1 // where nothing listens
		a.req.Connections["spark"] = c
		if _, err := a.look(); err == nil || !strings.Contains(err.Error(), "does not take the application") {
			t.Errorf("a server that was never there is %v", err)
		}
	})
}

func TestAJobThatTheServerForgets(t *testing.T) {
	eachFake(t, func(t *testing.T, f *fake, a *attempt, id string) {
		if _, err := a.look(); err != nil {
			t.Fatal(err)
		}
		f.state(id, "")
		if _, err := a.look(); err == nil || !strings.Contains(err.Error(), "does not know the application") {
			t.Errorf("%v", err)
		}
		if n := f.count("POST batches"); n != 1 {
			t.Errorf("it was submitted %d times", n)
		}
		if err := a.step().Stop(t.Context()); err != nil {
			t.Errorf("to stop it: %v", err)
		}
	})
}

func TestWhatIsSubmitted(t *testing.T) {
	eachFake(t, func(t *testing.T, f *fake, a *attempt, id string) {
		if _, err := a.look(); err != nil {
			t.Fatal(err)
		}
		got, _ := json.Marshal(f.bodies[0])
		want := fmt.Sprintf(`{"args":["1","b"],"batchType":"SPARK","className":"A","conf":{"kyuubi.batch.id":"%s","spark.executor.cores":"2","spark.files":"f","spark.jars":"x.jar,y.jar"},"name":"Nightly","resource":"s3://jars/a.jar"}`, id)
		if strings.HasPrefix(id, "brokoli-") {
			want = fmt.Sprintf(`{"args":["1","b"],"className":"A","conf":{"spark.app.name":"Nightly","spark.executor.cores":"2"},"file":"s3://jars/a.jar","files":["f"],"jars":["x.jar","y.jar"],"name":"%s"}`, id)
		}
		if string(got) != want {
			t.Errorf("submitted\n%s\nwant\n%s", got, want)
		}
	})
}

// Kyuubi may call the submission finished when the application is not well.
func TestAFinishedBatchWhoseApplicationFailed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"state":"FINISHED","appState":"FAILED","appDiagnostic":"out of memory"}`)
	}))
	defer server.Close()
	u, _ := url.Parse(server.URL)
	port, _ := strconv.Atoi(u.Port())
	a := newAttempt(t, action.Connection{Host: "http://" + u.Hostname(), Port: port, Extra: map[string]any{"api": "kyuubi"}}, jarConfig())
	if _, err := a.look(); err == nil || err.Error() != "the application ended as FAILED: out of memory" {
		t.Errorf("%v", err)
	}
}

func TestSQLWhenTheConnectionBreaks(t *testing.T) {
	config := func() map[string]any { return map[string]any{"sql": "INSERT INTO a SELECT 1; SELECT 1 AS a"} }

	t.Run("a server that was never there fails the step", func(t *testing.T) {
		f := newFake(t)
		f.fault("GET sessions", "before")
		a := newAttempt(t, f.connection("kyuubi"), config())
		if _, err := a.look(); err == nil {
			t.Error("it waits for a server that it has not reached once")
		}
	})
	t.Run("only the last statement gives rows", func(t *testing.T) {
		f := newFake(t)
		a := newAttempt(t, f.connection("kyuubi"), config())
		if done, err := a.look(); !done || err != nil {
			t.Fatal(done, err)
		}
		if rows, _ := a.records(); len(rows) != 2 || f.count("GET operations/o1/resultsetmetadata") != 1 {
			t.Errorf("rows %q, calls %q", rows, f.calls)
		}
	})
	t.Run("a statement is not handed over twice", func(t *testing.T) {
		f := newFake(t)
		f.fault("POST statement", "after")
		a := newAttempt(t, f.connection("kyuubi"), config())
		if _, err := a.look(); err == nil || !strings.Contains(err.Error(), "statement 1 of 2: the connection to Kyuubi broke") {
			t.Errorf("%v", err)
		}
		if n := f.count("POST sessions/s1/operations/statement"); n != 1 {
			t.Errorf("the statement was given %d times", n)
		}
	})
	t.Run("a page that is lost fails the step", func(t *testing.T) {
		f := newFake(t)
		f.fault("GET rowset", "page 2")
		a := newAttempt(t, f.connection("kyuubi"), config())
		if done, err := a.look(); done || err == nil || !strings.Contains(err.Error(), "did not all arrive") {
			t.Errorf("%v, %v", done, err)
		}
		if n := f.count("GET operations/o1/rowset"); n != 2 {
			t.Errorf("%d pages were asked for, want 2", n)
		}
	})
	t.Run("a look that gets no answer waits", func(t *testing.T) {
		f := newFake(t)
		a := newAttempt(t, f.connection("kyuubi"), config())
		a.state = json.RawMessage(`{"session":"s1","statement":0,"operation":"o1"}`)
		f.fault("GET operations", "before")
		if done, err := a.look(); done || err != nil || !strings.Contains(a.waited[0], "Kyuubi does not answer") {
			t.Errorf("%v, %v, %q", done, err, a.waited)
		}
		f.fault("GET operations", "")
		if done, err := a.look(); !done || err != nil {
			t.Errorf("%v, %v", done, err)
		}
		if rows, _ := a.records(); len(rows) != 2 || f.count("POST sessions/s1/operations/statement") != 1 {
			t.Errorf("rows %q, calls %q", rows, f.calls)
		}
	})
}

func TestProblem(t *testing.T) {
	for _, tc := range []struct{ kind, config, want string }{
		{JobType, `{"conn_id":"s","file":"a.jar","entry_class":"A"}`, ""},
		{JobType, `{"conn_id":"s","file":"a.py"}`, ""},
		{JobType, `{"conn_id":"s","file":"${param.file}"}`, ""},
		{JobType, `{"conn_id":"s","file":"a.jar"}`, "entry_class is missing"},
		{JobType, `{"conn_id":"s","entry_class":"A"}`, "file is missing"},
		{JobType, `{"file":"a.py"}`, "conn_id is missing"},
		{JobType, `{"conn_id":"s","file":"a.py","arg":1}`, `unknown field "arg"`},
		{SQLType, `{"conn_id":"s","sql":"SELECT 1"}`, ""},
		{SQLType, `{"conn_id":"s","sql":" -- none"}`, "no statement"},
		{SQLType, `{"sql":"SELECT 1"}`, "conn_id is missing"},
	} {
		err := Problem(tc.kind, json.RawMessage(tc.config))
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: %v, want %q", tc.config, err, tc.want)
		}
	}
}

func TestAConnectionThatDoesNotFit(t *testing.T) {
	for want, req := range map[string]*action.Request{
		`set api to "kyuubi" or "livy"`:        {Config: json.RawMessage(`{"conn_id":"s","file":"a.py"}`), Connections: map[string]action.Connection{"s": {Host: "h"}}},
		"needs Brokoli 0.34.2":                 {Config: json.RawMessage(`{"conn_id":"s","file":"a.py"}`)},
		"needs a connection to Kyuubi":         {Config: json.RawMessage(`{"conn_id":"s","sql":"SELECT 1"}`), Connections: map[string]action.Connection{"s": {Host: "h", Extra: map[string]any{"api": "livy"}}}},
		"has neither sql":                      {Config: json.RawMessage(`{"conn_id":"s"}`)},
		`the host of the connection "s": "ftp`: {Config: json.RawMessage(`{"conn_id":"s","file":"a.py"}`), Connections: map[string]action.Connection{"s": {Host: "ftp://h", Extra: map[string]any{"api": "livy"}}}},
	} {
		if _, err := Open(req, nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want %q", err, want)
		}
	}
}

func TestCause(t *testing.T) {
	for want, log := range map[string]string{
		"":                          "INFO all is well",
		"a.B: no":                   "INFO\nException in thread \"main\" a.B: no\n\tat x\nCaused by: c.D: deeper",
		"c.D: deeper":               "Exception in thread \"main\" java.lang.reflect.UndeclaredThrowableException\n\tat x\nCaused by: c.D: deeper\n\tat y",
		"ValueError: x":             "Traceback (most recent call last):\n  File \"a.py\"\n    int()\nValueError: x\nException in thread \"main\" org.apache.spark.SparkUserAppException: User application exited with 1",
		"Failed to load class a.B.": "Error: Failed to load class a.B.\nException in thread \"main\" x.Y: z",
	} {
		if got := cause(strings.Split(log, "\n")); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}
