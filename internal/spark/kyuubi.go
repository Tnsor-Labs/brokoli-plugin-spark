package spark

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// kyuubi starts applications as batches of Apache Kyuubi. It takes a batch id
// from its client, and answers a second submission with the first.
type kyuubi struct{ api *rest.Client }

func (kyuubi) name() string { return "Kyuubi" }

func (k kyuubi) submit(ctx context.Context, id, title string, c *jobConfig) error {
	conf := c.settings()
	conf["kyuubi.batch.id"] = id
	for name, files := range map[string][]string{"spark.jars": c.Jars, "spark.submit.pyFiles": c.PyFiles, "spark.files": c.Files} {
		if len(files) > 0 {
			conf[name] = strings.Join(files, ",")
		}
	}
	args := make([]string, len(c.Args))
	for i, arg := range c.Args {
		args[i] = string(arg)
	}
	batch := map[string]any{"batchType": "SPARK", "resource": c.File, "className": c.EntryClass, "name": title, "conf": conf, "args": args}
	if c.python() {
		batch["batchType"] = "PYSPARK"
	}
	return explain(k.api.Do(ctx, http.MethodPost, []string{"api", "v1", "batches"}, nil, batch, nil))
}

func (k kyuubi) look(ctx context.Context, id string) (*application, error) {
	var b struct {
		AppID         string `json:"appId"`
		AppURL        string `json:"appUrl"`
		AppState      string `json:"appState"`
		AppDiagnostic string `json:"appDiagnostic"`
		State         string `json:"state"`
	}
	err := k.api.Do(ctx, http.MethodGet, []string{"api", "v1", "batches", id}, nil, nil, &b)
	if rest.IsStatus(err, http.StatusNotFound) {
		return nil, errUnknown
	}
	if err != nil {
		return nil, explain(err)
	}
	app := &application{ID: id, AppID: b.AppID, URL: b.AppURL, State: b.State, diagnosis: b.AppDiagnostic}
	switch b.State {
	case "FINISHED":
		app.ended = true
		// The submission may be over and the application not have ended well.
		if b.AppState == "FAILED" || b.AppState == "KILLED" {
			app.failed, app.State = true, b.AppState
		}
	case "ERROR", "CANCELED", "TIMEOUT", "CLOSED":
		app.ended, app.failed = true, true
	}
	return app, nil
}

func (k kyuubi) kill(ctx context.Context, id string) error {
	var answer struct {
		Success bool   `json:"success"`
		Message string `json:"msg"`
	}
	err := k.api.Do(ctx, http.MethodDelete, []string{"api", "v1", "batches", id}, nil, nil, &answer)
	if rest.IsStatus(err, http.StatusNotFound) {
		return nil
	}
	if err != nil || answer.Success {
		return explain(err)
	}
	// It also answers so for a batch that has ended by itself.
	if app, err := k.look(ctx, id); err == nil && app.ended {
		return nil
	}
	return fmt.Errorf("the application %s is not stopped, as Kyuubi says: %s", id, cmp.Or(answer.Message, "it does not say why"))
}

const logPage = 5000

func (k kyuubi) log(ctx context.Context, id string) (lines []string, err error) {
	for {
		var page struct {
			Rows []string `json:"logRowSet"`
		}
		query := url.Values{"from": {fmt.Sprint(len(lines))}, "size": {fmt.Sprint(logPage)}}
		if err := k.api.Do(ctx, http.MethodGet, []string{"api", "v1", "batches", id, "localLog"}, query, nil, &page); err != nil {
			return lines, explain(err)
		}
		lines = append(lines, page.Rows...)
		if len(page.Rows) < logPage {
			return lines, nil
		}
	}
}
