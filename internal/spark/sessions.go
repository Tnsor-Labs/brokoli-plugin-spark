package spark

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// sessions are the SQL sessions of Apache Kyuubi.
type sessions struct{ api *rest.Client }

func (s sessions) do(ctx context.Context, method string, path []string, query url.Values, body, out any) error {
	return explain(s.api.Do(ctx, method, append([]string{"api", "v1"}, path...), query, body, out))
}

type handle struct {
	ID string `json:"identifier"`
}

func (s sessions) open(ctx context.Context, settings map[string]string) (string, error) {
	var h handle
	err := s.do(ctx, http.MethodPost, []string{"sessions"}, nil, map[string]any{"configs": settings}, &h)
	return h.ID, err
}

// named are the open sessions with a name.
func (s sessions) named(ctx context.Context, name string) (ids []string, err error) {
	var all []struct {
		handle
		Name string            `json:"sessionName"`
		Conf map[string]string `json:"conf"`
	}
	err = s.do(ctx, http.MethodGet, []string{"sessions"}, nil, nil, &all)
	for _, one := range all {
		if cmp.Or(one.Conf["kyuubi.session.name"], one.Name) == name {
			ids = append(ids, one.ID)
		}
	}
	return ids, err
}

func (s sessions) close(ctx context.Context, id string) error {
	err := s.do(ctx, http.MethodDelete, []string{"sessions", id}, nil, nil, nil)
	if noSession(err) {
		return nil
	}
	return err
}

func (s sessions) execute(ctx context.Context, session, statement string) (string, error) {
	var h handle
	err := s.do(ctx, http.MethodPost, []string{"sessions", session, "operations", "statement"}, nil, map[string]any{"statement": statement, "runAsync": true}, &h)
	return h.ID, err
}

// done reports whether a statement is over. Its error is that of the statement.
func (s sessions) done(ctx context.Context, operation string) (bool, error) {
	var event struct {
		State     string `json:"state"`
		Exception *struct {
			Message string `json:"message"`
		} `json:"exception"`
	}
	if err := s.do(ctx, http.MethodGet, []string{"operations", operation, "event"}, nil, nil, &event); err != nil {
		return false, err
	}
	switch event.State {
	case "FINISHED_STATE":
		return true, nil
	case "ERROR_STATE", "CANCELED_STATE", "TIMEDOUT_STATE", "CLOSED_STATE":
		if event.Exception != nil && event.Exception.Message != "" {
			return false, errors.New(reason(event.Exception.Message))
		}
		return false, errors.New("the statement ended as " + strings.ToLower(strings.TrimSuffix(event.State, "_STATE")))
	}
	return false, nil
}

func (s sessions) cancel(ctx context.Context, operation string) error {
	return s.do(ctx, http.MethodPut, []string{"operations", operation}, nil, map[string]string{"action": "CANCEL"}, nil)
}

type column struct {
	Name string `json:"columnName"`
	Type string `json:"dataType"`
}

func (s sessions) columns(ctx context.Context, operation string) ([]column, error) {
	var answer struct {
		Columns []column `json:"columns"`
	}
	err := s.do(ctx, http.MethodGet, []string{"operations", operation, "resultsetmetadata"}, nil, nil, &answer)
	return answer.Columns, err
}

// next are the rows after those of the last call, or none at the end.
func (s sessions) next(ctx context.Context, operation string) ([][]any, error) {
	var answer struct {
		Rows []struct {
			Fields []struct {
				Value any `json:"value"`
			} `json:"fields"`
		} `json:"rows"`
	}
	query := url.Values{"maxrows": {"5000"}, "fetchorientation": {"FETCH_NEXT"}}
	if err := s.api.Take(ctx, []string{"api", "v1", "operations", operation, "rowset"}, query, &answer); err != nil {
		return nil, explain(err)
	}
	rows := make([][]any, len(answer.Rows))
	for i, row := range answer.Rows {
		rows[i] = make([]any, len(row.Fields))
		for j, field := range row.Fields {
			rows[i][j] = field.Value
		}
	}
	return rows, nil
}

// noSession reports whether err says that the session, or a statement in it,
// is not there.
func noSession(err error) bool {
	return rest.IsStatus(err, http.StatusNotFound) &&
		(strings.Contains(err.Error(), "Invalid SessionHandle") || strings.Contains(err.Error(), "Invalid OperationHandle"))
}
