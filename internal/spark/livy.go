package spark

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// livy starts applications as batches of Apache Livy. It numbers them itself,
// but refuses a second one with the same name, and finds one by its name.
type livy struct{ api *rest.Client }

func (livy) name() string { return "Livy" }

// batch is the name of an application. One of digits only would be a number.
func (livy) batch(id string) string { return "brokoli-" + id }

func (l livy) submit(ctx context.Context, id, title string, c *jobConfig) error {
	conf := c.settings()
	if _, set := conf["spark.app.name"]; !set {
		conf["spark.app.name"] = title
	}
	body := map[string]any{"file": c.File, "name": l.batch(id), "conf": conf}
	if c.EntryClass != "" {
		body["className"] = c.EntryClass
	}
	if len(c.Args) > 0 {
		body["args"] = c.Args
	}
	for name, files := range map[string][]string{"jars": c.Jars, "pyFiles": c.PyFiles, "files": c.Files} {
		if len(files) > 0 {
			body[name] = files
		}
	}
	err := l.api.Do(ctx, http.MethodPost, []string{"batches"}, nil, body, nil)
	if rest.IsStatus(err, http.StatusBadRequest) && strings.Contains(err.Error(), "Duplicate session name") {
		return nil
	}
	return explain(err)
}

func (l livy) look(ctx context.Context, id string) (*application, error) {
	var b struct {
		AppID   string             `json:"appId"`
		State   string             `json:"state"`
		AppInfo map[string]*string `json:"appInfo"`
	}
	err := l.api.Do(ctx, http.MethodGet, []string{"batches", l.batch(id)}, nil, nil, &b)
	if rest.IsStatus(err, http.StatusNotFound) {
		return nil, errUnknown
	}
	if err != nil {
		return nil, explain(err)
	}
	app := &application{ID: id, AppID: b.AppID, State: b.State}
	if u := b.AppInfo["sparkUiUrl"]; u != nil {
		app.URL = *u
	}
	switch b.State {
	case "success":
		app.ended = true
	case "dead", "error", "killed":
		app.ended, app.failed = true, true
	}
	return app, nil
}

func (l livy) kill(ctx context.Context, id string) error {
	err := l.api.Do(ctx, http.MethodDelete, []string{"batches", l.batch(id)}, nil, nil, nil)
	if rest.IsStatus(err, http.StatusNotFound) {
		return nil
	}
	return explain(err)
}

func (l livy) log(ctx context.Context, id string) ([]string, error) {
	var page struct {
		Log []string `json:"log"`
	}
	// from -1 is the end of it.
	err := l.api.Do(ctx, http.MethodGet, []string{"batches", l.batch(id), "log"}, url.Values{"from": {"-1"}, "size": {"1000"}}, nil, &page)
	return page.Log, explain(err)
}
