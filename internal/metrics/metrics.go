package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
)

// Registry is a dependency-free Prometheus text exposition. Labels are passed
// as alternating name/value pairs.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*counter
}

type counter struct {
	name   string
	labels []string
	help   string
	value  float64
}

func New() *Registry {
	return &Registry{counters: map[string]*counter{}}
}

func (r *Registry) Inc(name, help string, labels ...string) {
	r.Add(name, help, 1, labels...)
}

// Add increments a counter by v; use it for *_sum series.
func (r *Registry) Add(name, help string, v float64, labels ...string) {
	if len(labels)%2 != 0 {
		labels = labels[:len(labels)-1]
	}
	key := name + "\x00" + joinLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counters[key]
	if !ok {
		c = &counter{name: name, labels: append([]string(nil), labels...), help: help}
		r.counters[key] = c
	}
	c.value += v
}

func (r *Registry) WriteProm(w io.Writer) {
	r.mu.Lock()
	list := make([]counter, 0, len(r.counters))
	for _, c := range r.counters {
		list = append(list, counter{name: c.name, labels: append([]string(nil), c.labels...), help: c.help, value: c.value})
	}
	r.mu.Unlock()
	sort.Slice(list, func(i, j int) bool {
		if list[i].name != list[j].name {
			return list[i].name < list[j].name
		}
		return joinLabels(list[i].labels) < joinLabels(list[j].labels)
	})
	seenHelp := map[string]bool{}
	for _, c := range list {
		if !seenHelp[c.name] {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
			seenHelp[c.name] = true
		}
		fmt.Fprintf(w, "%s%s %g\n", c.name, renderLabels(c.labels), c.value)
	}
}

func joinLabels(labels []string) string {
	out := ""
	for i := 0; i+1 < len(labels); i += 2 {
		out += labels[i] + "=" + labels[i+1] + ";"
	}
	return out
}

func renderLabels(labels []string) string {
	if len(labels) == 0 {
		return ""
	}
	out := "{"
	for i := 0; i+1 < len(labels); i += 2 {
		if i > 0 {
			out += ","
		}
		out += labels[i] + "=" + fmt.Sprintf("%q", labels[i+1])
	}
	return out + "}"
}
