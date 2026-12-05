// Package domain holds the state machines and use cases of Thresh. It
// declares the ports it needs and imports neither the store nor the AWS
// SDK; cmd/ wires the store and the adapters into those ports.
package domain
