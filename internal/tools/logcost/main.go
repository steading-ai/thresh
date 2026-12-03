// Command logcost prints the monthly cost of each way docs/adr/0008-log-storage.md
// considers to store job logs, at the rates and chunk sizes the ADR
// compares, as the Markdown tables the ADR carries. A spec checks that the
// ADR's tables are this command's output.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"
)

// Rates are the sustained loads the ADR compares, in chunks per second.
var Rates = []float64{200, 1000}

// Sizes are the stored chunk sizes: the work order's 100 KiB, then the
// smaller and larger sizes the decision turns on.
var Sizes = []float64{100 * kib, 2 * kib, 10 * kib, 1024 * kib}

// RetainedGB is the volume of kept logs the idle column prices.
const RetainedGB = 100

func main() {
	if err := Write(os.Stdout, Workload); err != nil {
		fmt.Fprintln(os.Stderr, "logcost:", err)
		os.Exit(1)
	}
}

// Write writes every table of the ADR.
func Write(w io.Writer, a Assumptions) error {
	var b strings.Builder
	for i, size := range Sizes {
		if i == 0 {
			fmt.Fprintf(&b, "#### Monthly cost, chunks of %s\n\n", sizeName(size))
		} else {
			fmt.Fprintf(&b, "#### Sensitivity: chunks of %s\n\n", sizeName(size))
		}
		summary(&b, size, a)
	}
	for _, rate := range Rates {
		fmt.Fprintf(&b, "#### Itemized, %s chunks per second of %s\n\n", number(rate), sizeName(Sizes[0]))
		itemized(&b, Load{rate, Sizes[0]}, a)
	}
	fmt.Fprintf(&b, "#### Where DynamoDB items stop being cheaper than S3 objects\n\n")
	fmt.Fprintf(&b, "At any rate, a chunk of up to %s costs less as a DynamoDB item than as an S3 object with an index item.\n\n", sizeName(Crossover(a)))
	fmt.Fprintf(&b, "#### Prices, us-east-1, checked %s\n\n| Charge | Price | Source |\n|---|---|---|\n", checked)
	for _, s := range sources {
		fmt.Fprintf(&b, "| %s | %s | <%s> |\n", s.charge, s.price, s.url)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func summary(b *strings.Builder, size float64, a Assumptions) {
	fmt.Fprintf(b, "| Candidate | Idle, %d GB kept |", RetainedGB)
	for _, r := range Rates {
		fmt.Fprintf(b, " %s/s |", number(r))
	}
	b.WriteString("\n|---|---:|")
	for range Rates {
		b.WriteString("---:|")
	}
	b.WriteString("\n")
	for _, c := range Candidates {
		fmt.Fprintf(b, "| %s | %s |", c.Name, dollars(Idle(RetainedGB)))
		for _, r := range Rates {
			fmt.Fprintf(b, " %s |", dollars(Total(c.Bill(Load{r, size}, a))))
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(b, "| Edge, paid by every candidate | $0 |")
	for _, r := range Rates {
		fmt.Fprintf(b, " %s |", dollars(Total(Edge(Load{r, size}, a))))
	}
	b.WriteString("\n\n")
}

func itemized(b *strings.Builder, l Load, a Assumptions) {
	b.WriteString("| Candidate | Charge | Per month |\n|---|---|---:|\n")
	for _, c := range Candidates {
		for _, ch := range c.Bill(l, a) {
			fmt.Fprintf(b, "| %s | %s | %s |\n", c.Name, ch.Name, dollars(ch.Dollars))
		}
	}
	for _, ch := range Edge(l, a) {
		fmt.Fprintf(b, "| Edge | %s | %s |\n", ch.Name, dollars(ch.Dollars))
	}
	b.WriteString("\n")
}

// Crossover is the largest chunk, in steps of 256 bytes, that costs less
// as a DynamoDB item than as an S3 object.
func Crossover(a Assumptions) float64 {
	l := Load{Rate: 1}
	var best float64
	for size := 256.0; size <= 64*kib; size += 256 {
		l.Bytes = size
		if Total(dynamoItems(l, a)) < Total(s3Objects(l, a)) {
			best = size
		}
	}
	return best
}

func sizeName(bytes float64) string {
	switch {
	case bytes >= kib*kib && int(bytes)%int(kib*kib) == 0:
		return fmt.Sprintf("%d MiB", int(bytes/(kib*kib)))
	case int(bytes)%int(kib) == 0:
		return fmt.Sprintf("%d KiB", int(bytes/kib))
	}
	return fmt.Sprintf("%.2f KiB", bytes/kib)
}

// dollars formats an amount to the cent below $100 and to the dollar
// above, with thousands separated.
func dollars(d float64) string {
	if d < 100 {
		return fmt.Sprintf("$%.2f", d)
	}
	return "$" + number(d)
}

func number(f float64) string {
	s := fmt.Sprintf("%.0f", f)
	var out []byte
	for i := range len(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, s[i])
	}
	return string(out)
}
