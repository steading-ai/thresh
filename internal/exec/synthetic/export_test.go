package synthetic

// Delays are the waits each policy gives after 1 to n failures, for specs
// that check them against the retry matrix.
func Delays(op string, n int) []Range {
	p := map[string]policy{"register": registerPolicy, "acquire": acquirePolicy, "start": startPolicy}[op]
	out := make([]Range, n)
	for k := 1; k <= n; k++ {
		lo, hi := p.delay(k), p.delay(k)
		for range 200 {
			d := p.delay(k)
			lo, hi = min(lo, d), max(hi, d)
		}
		out[k-1] = Range{Min: lo.Seconds(), Max: hi.Seconds()}
	}
	return out
}

// Range is the least and greatest of sampled waits, in seconds.
type Range struct{ Min, Max float64 }
