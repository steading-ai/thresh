// Command sleeper is a Lambda custom runtime for the emulator specs. It
// speaks the Runtime API directly
// (https://docs.aws.amazon.com/lambda/latest/dg/runtimes-api.html): each
// invocation logs "sleeper: invoked" to stderr, sleeps for the event's
// sleep_ms, then answers with the invocation's request ID.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	api := "http://" + os.Getenv("AWS_LAMBDA_RUNTIME_API") + "/2018-06-01/runtime/invocation/"
	for {
		resp, err := http.Get(api + "next")
		if err != nil {
			fmt.Fprintln(os.Stderr, "sleeper:", err)
			os.Exit(1)
		}
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		fmt.Fprintln(os.Stderr, "sleeper: invoked", id)
		var event struct {
			SleepMS int `json:"sleep_ms"`
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		_ = json.Unmarshal(body, &event)
		time.Sleep(time.Duration(event.SleepMS) * time.Millisecond)
		out, err := http.Post(api+id+"/response", "application/json", strings.NewReader(`{"request_id":"`+id+`"}`))
		if err != nil {
			fmt.Fprintln(os.Stderr, "sleeper:", err)
			os.Exit(1)
		}
		_ = out.Body.Close()
	}
}
