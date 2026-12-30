package spark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
	"github.com/Tnsor-Labs/brokoli-plugin-go/script"
)

type sqlConfig struct {
	common
	SQL string `json:"sql"`

	statements []string
}

func readSQL(raw json.RawMessage) (*sqlConfig, error) {
	c := new(sqlConfig)
	if err := config.Decode(raw, c); err != nil {
		return nil, err
	}
	if c.statements = script.Split(c.SQL, script.Dialect{NestedComments: true, Blocks: true}); len(c.statements) == 0 {
		return nil, errors.New("sql has no statement")
	}
	return c, c.problem()
}

// sqlState is what the next look at a script needs.
type sqlState struct {
	Session   string `json:"session,omitempty"`
	Statement int    `json:"statement"`           // the one that runs or comes next, from 0
	Operation string `json:"operation,omitempty"` // it was handed over
}

// sqlStep runs the statements of a script one after another in one session, so
// that each sees the temporary views and settings of those before it.
type sqlStep struct {
	*sqlConfig
	run      action.Run
	sessions sessions
	state    sqlState
}

func openSQL(req *action.Request, state json.RawMessage) (action.Step, error) {
	c, err := readSQL(req.Config)
	if err != nil {
		return nil, err
	}
	client, api, err := connect(req, c.ConnID)
	if err != nil {
		return nil, err
	}
	if api != kyuubiAPI {
		return nil, fmt.Errorf("a Spark SQL step needs a connection to Kyuubi, and %q leads to Livy, which returns no more than the first rows of a query", c.ConnID)
	}
	s := &sqlStep{sqlConfig: c, run: req.Run, sessions: sessions{client}}
	return s, config.Restore(state, &s.state)
}

func (s *sqlStep) State() any { return s.state }

// session is the name of this attempt's session.
func (s *sqlStep) session() string { return "brokoli-" + uuid(s.run.Key) }

func (s *sqlStep) Look(ctx context.Context, out *action.Output) (bool, string, error) {
	resumed := s.state.Session != ""
	message, err := s.look(ctx, out)
	if resumed && rest.Unreachable(err) {
		return false, "Kyuubi does not answer: " + err.Error(), nil // it may be a restart of what is in front of it
	}
	if resumed && noSession(err) {
		err = errors.New("the session of the script is closed: Kyuubi was restarted, or did not hear of it for longer than its kyuubi.session.idle.timeout")
	}
	if err != nil && len(s.statements) > 1 {
		err = fmt.Errorf("statement %d of %d: %w", min(s.state.Statement+1, len(s.statements)), len(s.statements), err)
	}
	return err == nil && message == "", message, err
}

// look does what can be done at once. A message says what the script waits for.
func (s *sqlStep) look(ctx context.Context, out *action.Output) (message string, err error) {
	if s.state.Session == "" {
		// The same attempt may have been here before, on a machine that is
		// gone. What it left must not run beside this.
		if err := s.closeLeft(ctx); err != nil {
			return "", err
		}
		settings := s.settings()
		settings["kyuubi.session.name"] = s.session()
		if s.state.Session, err = s.sessions.open(ctx, settings); err != nil {
			return "", err
		}
	}
	for s.state.Statement < len(s.statements) {
		if s.state.Operation == "" {
			s.state.Operation, err = s.sessions.execute(ctx, s.state.Session, s.statements[s.state.Statement])
			if rest.Unreachable(err) {
				// It may run or not. To hand it over again could write its rows twice.
				err = fmt.Errorf("the connection to Kyuubi broke while it got the statement: %s", err)
			}
			if err != nil {
				return "", err
			}
		}
		done, err := s.sessions.done(ctx, s.state.Operation)
		if err != nil {
			return "", err
		}
		if !done {
			return fmt.Sprintf("statement %d/%d is running", s.state.Statement+1, len(s.statements)), nil
		}
		// The rows of a statement in the middle have nowhere to go.
		if s.state.Statement == len(s.statements)-1 {
			if err := s.rows(ctx, out); err != nil {
				return "", err
			}
		}
		s.state.Statement, s.state.Operation = s.state.Statement+1, ""
	}
	_ = s.sessions.close(ctx, s.state.Session) // it would time out by itself
	return "", nil
}

func (s *sqlStep) rows(ctx context.Context, out *action.Output) error {
	columns, err := s.sessions.columns(ctx, s.state.Operation)
	if err != nil {
		return err
	}
	for _, c := range columns {
		if c.Type == "BINARY_TYPE" {
			return fmt.Errorf("the column %s is binary, and Kyuubi's REST API damages such values: select base64(%s) or hex(%s) in its place", c.Name, c.Name, c.Name)
		}
	}
	for {
		page, err := s.sessions.next(ctx, s.state.Operation)
		if err != nil {
			// A page is given once. To ask again would leave rows out.
			return fmt.Errorf("the rows of the query did not all arrive: %s", err)
		}
		if len(page) == 0 {
			return nil
		}
		for _, row := range page {
			if len(row) != len(columns) {
				return fmt.Errorf("a row has %d values for %d columns", len(row), len(columns))
			}
			fields := make([]action.Field, len(row))
			for i, value := range row {
				fields[i] = action.Field{Name: columns[i].Name, Value: cell(columns[i].Type, value)}
			}
			if err := out.Record(fields...); err != nil {
				return err
			}
		}
	}
}

// cell is a value as Brokoli has it. Kyuubi has a list, a map and a struct as
// the text of their JSON.
func cell(kind string, value any) any {
	text, ok := value.(string)
	if !ok {
		return value
	}
	if slices.Contains([]string{"ARRAY_TYPE", "MAP_TYPE", "STRUCT_TYPE"}, kind) && json.Valid([]byte(text)) {
		return json.RawMessage(text)
	}
	return value
}

func (s *sqlStep) closeLeft(ctx context.Context) error {
	left, err := s.sessions.named(ctx, s.session())
	for _, id := range left {
		err = errors.Join(err, s.sessions.close(ctx, id))
	}
	return err
}

func (s *sqlStep) Stop(ctx context.Context) error {
	if s.state.Session == "" {
		return s.closeLeft(ctx)
	}
	if s.state.Operation != "" {
		_ = s.sessions.cancel(ctx, s.state.Operation) // closing the session ends it too
	}
	return s.sessions.close(ctx, s.state.Session)
}
