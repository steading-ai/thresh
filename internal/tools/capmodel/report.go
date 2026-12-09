package main

import (
	"fmt"
	"strconv"
	"strings"
)

// Op is what the report measured of one edge operation.
type Op struct {
	Requests         int
	P95, Read, Write float64
}

// Function is what the report measured of one function's invocations.
type Function struct {
	Invocations     int
	Read, Write, Ms float64
}

// Scenario is what the model reads of one scenario of the load report.
type Scenario struct {
	Name    string
	Anchor  string
	Jobs    int
	Edge    map[string]Op
	Funcs   map[string]Function
	Records int
}

// Parse reads the scenario named name from report, the text of
// docs/load/report.md.
func Parse(report, name string) (Scenario, error) {
	sc := Scenario{Name: name, Anchor: strings.ToLower(strings.ReplaceAll(name, " ", "-")), Edge: map[string]Op{}, Funcs: map[string]Function{}}
	var section, table string
	for l := range strings.Lines(report) {
		l = strings.TrimSpace(l)
		switch {
		case strings.HasPrefix(l, "## "):
			section, table = strings.TrimPrefix(l, "## "), ""
			continue
		case strings.HasPrefix(l, "### "):
			table = strings.TrimPrefix(l, "### ")
			continue
		}
		cells := row(l)
		if section == "" && len(cells) >= 2 && cells[0] == name {
			n, err := strconv.Atoi(cells[1])
			if err != nil {
				return sc, fmt.Errorf("%s's jobs: %w", name, err)
			}
			sc.Jobs = n
		}
		if section != name {
			continue
		}
		if strings.HasPrefix(l, "Runnable to reservation") {
			i := strings.Index(l, " batches of ")
			if i < 0 {
				return sc, fmt.Errorf("%s names no stream records", name)
			}
			if _, err := fmt.Sscanf(l[i+len(" batches of "):], "%d", &sc.Records); err != nil {
				return sc, fmt.Errorf("%s's stream records: %w", name, err)
			}
		}
		if len(cells) < 2 || !strings.HasPrefix(cells[0], "`") {
			continue
		}
		key := strings.Trim(cells[0], "`")
		nums, err := floats(cells[1:])
		if err != nil {
			return sc, fmt.Errorf("%s, %s: %w", name, key, err)
		}
		switch {
		case table == "Edge operations" && len(nums) == 7:
			sc.Edge[key] = Op{Requests: int(nums[0]), P95: nums[2], Read: nums[5], Write: nums[6]}
		case table == "DynamoDB capacity per invocation" && len(nums) == 7:
			sc.Funcs[key] = Function{Invocations: int(nums[0]), Read: nums[3], Write: nums[4], Ms: nums[5]}
		}
	}
	if sc.Jobs == 0 || len(sc.Edge) == 0 || len(sc.Funcs) == 0 {
		return sc, fmt.Errorf("the report has no scenario %s with its edge operations and functions", name)
	}
	return sc, nil
}

// row is a markdown table row's cells, or nothing for another line.
func row(l string) []string {
	if !strings.HasPrefix(l, "|") {
		return nil
	}
	cells := strings.Split(strings.Trim(l, "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	return cells
}

func floats(cells []string) ([]float64, error) {
	out := make([]float64, len(cells))
	for i, c := range cells {
		v, err := strconv.ParseFloat(c, 64)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}
