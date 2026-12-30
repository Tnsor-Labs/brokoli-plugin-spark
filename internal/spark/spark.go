// Package spark has the steps that run on Apache Spark. Spark itself has no
// API to submit to, so they go through a server in front of it: Apache Kyuubi
// or Apache Livy.
package spark

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// The node types.
const (
	JobType = "spark_job"
	SQLType = "spark_sql"
)

// common is what both node types have in their config.
type common struct {
	ConnID string                 `json:"conn_id"`
	Name   string                 `json:"name"`
	Conf   map[string]config.Text `json:"conf"`
}

func (c *common) problem() error {
	if c.ConnID == "" {
		return errors.New("conn_id is missing: a saved connection to Kyuubi or Livy")
	}
	return nil
}

func (c *common) settings() map[string]string {
	settings := make(map[string]string, len(c.Conf)+4)
	for name, value := range c.Conf {
		settings[name] = string(value)
	}
	return settings
}

func (c *common) title(run action.Run) string { return cmp.Or(c.Name, run.NodeID) }

// Open makes the step of a request. It tells the node types apart by what they
// cannot do without, because a request does not name the type.
func Open(req *action.Request, state json.RawMessage) (action.Step, error) {
	var has struct{ SQL, File *json.RawMessage }
	if err := json.Unmarshal(req.Config, &has); err != nil {
		return nil, fmt.Errorf("the config of the step: %w", err)
	}
	switch {
	case has.SQL != nil:
		return openSQL(req, state)
	case has.File != nil:
		return openJob(req, state)
	}
	return nil, errors.New("the config has neither sql, for a Spark SQL step, nor file, for a Spark job")
}

// Problem is what is wrong with the config of a node before it runs, or nil.
func Problem(nodeType string, raw json.RawMessage) error {
	switch nodeType {
	case SQLType:
		_, err := readSQL(raw)
		return err
	case JobType:
		_, err := readJob(raw)
		return err
	}
	return nil
}

// What the extra of a connection names in api.
const (
	kyuubiAPI = "kyuubi"
	livyAPI   = "livy"
)

// connect is a client for the server of a connection, and which one it is.
func connect(req *action.Request, id string) (*rest.Client, string, error) {
	c, err := req.Connection(id)
	if err != nil {
		return nil, "", err
	}
	api, _ := c.Extra["api"].(string)
	port := map[string]int{kyuubiAPI: 10099, livyAPI: 8998}[api]
	if port == 0 {
		return nil, "", fmt.Errorf(`the connection %q does not say which server it leads to: set api to "kyuubi" or "livy" in its extra`, id)
	}
	headers := rest.Headers(c.Extra)
	if api == livyAPI {
		// Livy wants this of whoever changes something, if its protection
		// against forged requests is on. Its value does not matter.
		headers["X-Requested-By"] = "brokoli"
	}
	client, err := rest.New(rest.Address(c.Host, cmp.Or(c.Port, port)), c.Login, c.Password, headers)
	if err != nil {
		return nil, "", fmt.Errorf("the host of the connection %q: %w", id, err)
	}
	return client, api, nil
}
