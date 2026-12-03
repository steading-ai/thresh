// Command handler is a Lambda function for the gateway shim's specs: it
// answers each HTTP API request with what it received.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/steading-ai/workshop/lambdahttp"
)

func main() {
	lambda.Start(lambdahttp.HTTPAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sum := sha256.Sum256(body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"path":     r.URL.RequestURI(),
			"encoding": r.Header.Get("Content-Encoding"),
			"sha256":   hex.EncodeToString(sum[:]),
		})
	})))
}
