package spark

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// explain leaves of an answer that says no what it says: both servers put it
// into a JSON object, Kyuubi with the stack of its exceptions.
func explain(err error) error {
	e, ok := errors.AsType[*rest.Error](err)
	if !ok {
		return err
	}
	var body struct {
		Message string `json:"message"` // of Kyuubi
		Msg     string `json:"msg"`     // of Livy
	}
	if json.Unmarshal([]byte(e.Body), &body) != nil || body.Message+body.Msg == "" {
		return err
	}
	return &rest.Error{Status: e.Status, Body: reason(body.Message + body.Msg)}
}

var exception = regexp.MustCompile(`^(?:[a-z][\w$]*\.)+[A-Z][\w$]*(?:Exception|Error): `)

// reason is what the message of a Java exception says, without the names of
// the exceptions around it and without their stacks.
func reason(message string) string {
	message, _, _ = strings.Cut(message, "\n\tat ")
	message = strings.TrimSpace(strings.TrimPrefix(message, "org.apache.kyuubi.KyuubiSQLException: "))
	message = strings.TrimPrefix(message, "Error operating ExecuteStatement: ")
	for {
		at := exception.FindStringIndex(message)
		if at == nil || at[1] == len(message) {
			return message
		}
		message = message[at[1]:]
	}
}
