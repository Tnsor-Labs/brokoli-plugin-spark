package spark

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

type jobConfig struct {
	common
	File       string        `json:"file"`
	EntryClass string        `json:"entry_class"`
	Args       []config.Text `json:"args"`
	Jars       []string      `json:"jars"`
	PyFiles    []string      `json:"py_files"`
	Files      []string      `json:"files"`
}

func readJob(raw json.RawMessage) (*jobConfig, error) {
	c := new(jobConfig)
	if err := config.Decode(raw, c); err != nil {
		return nil, err
	}
	if c.File == "" {
		return nil, errors.New("file is missing: the address of a jar or a Python file, as the Spark cluster sees it")
	}
	if !c.python() && c.EntryClass == "" && !config.IsReference(c.File) {
		return nil, errors.New("entry_class is missing: the class with the main method of the jar")
	}
	return c, c.problem()
}

func (c *jobConfig) python() bool { return strings.HasSuffix(c.File, ".py") }

// application is one submission, which a server knows by its id.
type application struct {
	ID    string `json:"id"`
	AppID string `json:"app_id"` // what the cluster calls it
	State string `json:"state"`
	URL   string `json:"url"`

	ended, failed bool
	diagnosis     string
}

var errUnknown = errors.New("the server does not know the application")

// server starts applications. Its ids are chosen here, so that an application
// is started once however often it is asked for.
type server interface {
	name() string
	submit(ctx context.Context, id, title string, c *jobConfig) error
	// look returns errUnknown for an id that was not submitted, or is
	// forgotten.
	look(ctx context.Context, id string) (*application, error)
	kill(ctx context.Context, id string) error
	// log is the end of what the application, or its submission, wrote.
	log(ctx context.Context, id string) ([]string, error)
}

type jobState struct {
	Asked bool   `json:"asked"` // the server may have the application
	Seen  bool   `json:"seen"`  // it has it
	Said  string `json:"said,omitempty"`
}

type jobStep struct {
	*jobConfig
	run    action.Run
	server server
	id     string
	state  jobState
}

func openJob(req *action.Request, state json.RawMessage) (action.Step, error) {
	c, err := readJob(req.Config)
	if err != nil {
		return nil, err
	}
	client, api, err := connect(req, c.ConnID)
	if err != nil {
		return nil, err
	}
	s := &jobStep{jobConfig: c, run: req.Run, id: uuid(req.Run.Key), server: kyuubi{client}}
	if api == livyAPI {
		s.server = livy{client}
	}
	return s, config.Restore(state, &s.state)
}

// uuid is the same for the same key.
func uuid(key string) string {
	b := sha256.Sum256([]byte(key))
	b[6], b[8] = b[6]&0x0f|0x80, b[8]&0x3f|0x80 // version 8, whose content is free
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (s *jobStep) State() any { return s.state }

func (s *jobStep) Look(ctx context.Context, out *action.Output) (bool, string, error) {
	if !s.state.Seen {
		err := s.server.submit(ctx, s.id, s.title(s.run), s.jobConfig)
		if rest.Unreachable(err) && (s.state.Asked || !rest.NotSent(err)) {
			// It may have the application or not. To ask again starts nothing twice.
			s.state.Asked = true
			return false, s.away(err), nil
		}
		if err != nil {
			return false, "", fmt.Errorf("%s does not take the application: %w", s.server.name(), err)
		}
		s.state.Asked, s.state.Seen = true, true
		out.Log("info", fmt.Sprintf("submitted %s to %s as %s", s.File, s.server.name(), s.id))
	}
	app, err := s.server.look(ctx, s.id)
	switch {
	case rest.Unreachable(err):
		return false, s.away(err), nil // it may be a restart, and the application goes on
	case errors.Is(err, errUnknown):
		return false, "", fmt.Errorf("%s does not know the application %s any more: it was restarted, or forgets what has ended sooner than this step asked", s.server.name(), s.id)
	case err != nil:
		return false, "", err
	}
	if said := strings.TrimSpace(app.AppID + " " + app.URL); said != "" && said != s.state.Said {
		s.state.Said = said
		out.Log("info", "the application is "+said)
	}
	switch {
	case app.failed:
		return false, "", s.failure(ctx, out, app)
	case !app.ended:
		return false, "the application is " + app.State, nil
	}
	return true, "", out.Record(
		action.Field{Name: "id", Value: app.ID}, action.Field{Name: "app_id", Value: app.AppID},
		action.Field{Name: "name", Value: s.title(s.run)}, action.Field{Name: "state", Value: app.State})
}

func (s *jobStep) away(err error) string { return s.server.name() + " does not answer: " + err.Error() }

// failure says why an application failed, as far as its log does, and writes
// the end of the log to that of the run.
func (s *jobStep) failure(ctx context.Context, out *action.Output, app *application) error {
	message := "the application ended as " + app.State
	lines, err := s.server.log(ctx, s.id)
	if err != nil {
		out.Log("warn", "the log of the application is not there: "+err.Error())
	}
	if len(lines) > 0 {
		out.Log("error", strings.Join(lines[max(0, len(lines)-shownLines):], "\n"))
	}
	if why := cause(lines); why != "" {
		message += ": " + why
	} else if app.diagnosis != "" {
		message += ": " + app.diagnosis
	}
	return errors.New(message)
}

const shownLines = 60

// cause is the line of a log that says what went wrong: what spark-submit
// says, the last line of a traceback, or the exception of the driver.
func cause(lines []string) string {
	thrown, traceback, inTraceback := "", "", false
	for _, line := range lines {
		if said, ok := strings.CutPrefix(line, "Error: "); ok {
			return said
		}
		if exception, ok := cutTo(line, `Exception in thread "main" `); ok && thrown == "" {
			thrown = exception
		}
		// Of an application that runs for another user, this is only what
		// the exception was wrapped in.
		if exception, ok := strings.CutPrefix(line, "Caused by: "); ok && strings.HasPrefix(thrown, "java.lang.reflect.UndeclaredThrowableException") {
			thrown = exception
		}
		switch {
		case strings.HasPrefix(line, "Traceback (most recent call last)"):
			inTraceback = true
		case inTraceback && line != "" && !strings.HasPrefix(line, " "):
			traceback, inTraceback = line, false
		}
	}
	return strings.TrimSpace(cmp.Or(traceback, thrown))
}

// cutTo is what follows mark in a line.
func cutTo(line, mark string) (string, bool) {
	_, rest, found := strings.Cut(line, mark)
	return rest, found
}

func (s *jobStep) Stop(ctx context.Context) error {
	// Also when no answer has said that the application is there.
	return s.server.kill(ctx, s.id)
}
