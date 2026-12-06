// Command bench measures td-go's native write path against the official CGO driver on one server.
//
// That comparison is the only one that makes the throughput target mean something: a codec
// benchmark on synthetic input says the frame builder is fast, and says nothing about whether a
// submit assembled in Go lands rows as fast as `libtaos` submits them.
//
// Every workload writes the same dataset -- the same child tables, the same values, the same batch
// shape, one table per call -- through a different route, so a difference belongs to the route
// rather than to the data or to how the work was sliced.
//
// Two things have to be true for it to run:
//
//   - libtaos has to be present for the CGO baseline. `make bench-lib` extracts it from the TDengine
//     image into .bench/, and `make bench-cgo` builds and runs this command against it.
//   - the client has to reach taosd at the address that dnode registered itself under, because a
//     submit goes to the owning dnode at *that* address. For a container that means a
//     `--network host` one rather than a published port. See `make bench-server`.
//
// The tool drops and recreates the database it writes into unless -keep is given, so point it at a
// server that may be overwritten.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/maczh/td-go/v3/td"
)

// maxSQL is what a text insert can carry: taosd refuses a statement longer than 1 MB, which is why
// driver-go's own benchmark caps its rows-per-table parameter.
const maxSQL = 1 << 20

func main() {
	cfg, err := parseFlags()
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(2)
	}
	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

type config struct {
	native   string
	ws       string
	user     string
	pass     string
	db       string
	stable   string
	tables   int
	rows     int
	runs     int
	vgroups  int
	minRatio float64
	keep     bool
	only     []string
	cpu      string
}

func parseFlags() (config, error) {
	var c config
	var only string
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.StringVar(&c.native, "native", "127.0.0.1:6030", "taosd address the native route dials")
	fs.StringVar(&c.ws, "ws", "127.0.0.1:6041", "taosadapter address, used for DDL and the SQL workloads")
	fs.StringVar(&c.user, "user", "root", "user")
	fs.StringVar(&c.pass, "pass", "taosdata", "password")
	fs.StringVar(&c.db, "db", "tdgo_bench", "database to write into; dropped and recreated unless -keep")
	fs.StringVar(&c.stable, "stable", "meters", "super table the workloads write children of")
	fs.IntVar(&c.tables, "tables", 100, "child tables per run")
	fs.IntVar(&c.rows, "rows", 1000, "rows per table per run")
	fs.IntVar(&c.runs, "runs", 3, "times to repeat each workload; the median is reported")
	fs.IntVar(&c.vgroups, "vgroups", 4, "vgroups for the database, so writes spread over vnodes")
	fs.Float64Var(&c.minRatio, "min-ratio", 0.8, "fail below this fraction of the CGO stmt2 throughput")
	fs.BoolVar(&c.keep, "keep", false, "reuse the database instead of dropping it")
	fs.StringVar(&only, "only", "", "comma-separated subset of workload names to run")
	fs.StringVar(&c.cpu, "cpuprofile", "", "write a CPU profile of the timed work to this file")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return c, err
	}
	if c.tables < 1 || c.rows < 1 || c.runs < 1 {
		return c, fmt.Errorf("-tables, -rows and -runs have to be at least 1")
	}
	if only != "" {
		c.only = strings.Split(only, ",")
	}
	return c, nil
}

// point is one row of the workload, in the schema the super table below has.
type point struct {
	ts      time.Time
	current float32
	voltage int32
	phase   float32
}

// batch is the data one table gets.
type batch struct {
	table    string
	groupID  int32
	location string
	points   []point
}

// dataset builds one run's rows, for every table, from a seed that depends only on the run and the table: a
// benchmark that re-randomised inside the timed section measures the random number generator, and one that
// hands the routes different values compares nothing.
//
// One run at a time rather than every run up front, because a plan of 15 runs x 500 tables x 1000 rows is
// 240MB of live, pointer-bearing values -- time.Time carries a *Location -- and the collector then spends
// more of the comparison marking the harness than any route spends writing. At -rows 3000 and -runs 15 it is
// 7GB, which is a swap, not a benchmark.
func dataset(c config, run int, start time.Time) []batch {
	set := make([]batch, c.tables)
	for i := range set {
		r := rand.New(rand.NewSource(int64(run*1_000_003 + i)))
		rows := make([]point, c.rows)
		for j := range rows {
			rows[j] = point{
				ts:      start.Add(time.Duration(j) * time.Millisecond),
				current: float32(r.NormFloat64()*8 + 220),
				voltage: int32(r.Intn(300)),
				phase:   float32(r.NormFloat64()*0.05 + 0.5),
			}
		}
		// Each run writes its own children so that no run pays for merging another one's rows.
		set[i] = batch{
			table:    fmt.Sprintf("r%d_d%05d", run, i),
			groupID:  int32(i%10) + 1,
			location: fmt.Sprintf("location_%05d", i),
			points:   rows,
		}
	}
	return set
}

// writeFunc sends one table's rows and reports how many the server took.
type writeFunc func(context.Context, batch) (int64, error)

// workload is one route through the same dataset.
type workload struct {
	name string
	// prepare opens whatever the route needs and returns the writer plus its teardown, so that a
	// statement prepared per session -- as any real caller would -- stays out of the timed loop.
	prepare func(context.Context, config) (writeFunc, func(), error)
	// cgo marks the routes that need libtaos, so the rest still run on a machine without it.
	cgo bool
	// gate marks the routes held to -min-ratio. The SQL-text pair is not: the adapter route is meant to
	// cost more than a native submit, and grading it against the target would only teach people to pass
	// the flag.
	gate bool
}

// session is one workload with its connection open and its timings coming in.
//
// The runs interleave -- every route does run 0, then every route does run 1 -- rather than one route doing
// all its runs back to back, because a route measured after another has filled the database with a million
// rows and set a compaction going is measured on a different server. Each route writes its own child tables
// per run, so the runs stay independent of each other either way. The order within a round rotates, so that
// the one server-wide effect that does remain -- a round leaving a backlog for whoever goes next -- falls on
// every route equally rather than on whichever one happens to be listed last.
type session struct {
	workload
	write writeFunc
	secs  []float64
	rows  int64
}

func (s *session) step(ctx context.Context, run int, set []batch) error {
	var total int64
	began := time.Now()
	for _, b := range set {
		n, err := s.write(ctx, b)
		if err != nil {
			return fmt.Errorf("%s: run %d, table %s: %w", s.name, run, b.table, err)
		}
		total += n
	}
	if total == 0 {
		return fmt.Errorf("%s: run %d reported no rows written", s.name, run)
	}
	s.secs = append(s.secs, time.Since(began).Seconds())
	s.rows = total
	return nil
}

func (s *session) result() result {
	med := median(s.secs)
	return result{name: s.name, secs: med, rows: s.rows, throughput: float64(s.rows) / med, gated: s.gate}
}

type result struct {
	name       string
	secs       float64
	rows       int64
	throughput float64
	gated      bool
}

func run(c config) error {
	ctx := context.Background()
	if err := setup(ctx, c); err != nil {
		return err
	}
	// Fixed for the whole comparison, so that every run of every route writes the same instants.
	start := time.Now().Add(-24 * time.Hour).Truncate(time.Millisecond)
	fmt.Printf("taosd %s  adapter %s  database %s\n%d tables x %d rows = %d rows per workload, %d runs\n\n",
		c.native, c.ws, c.db, c.tables, c.rows, c.tables*c.rows, c.runs)

	var sessions []*session
	for _, w := range workloads {
		if !c.wants(w.name) {
			continue
		}
		if w.cgo && !libtaosPresent() {
			fmt.Printf("%-14s skipped: no libtaos here (make bench-lib)\n", w.name)
			continue
		}
		write, teardown, err := w.prepare(ctx, c)
		if err != nil {
			return fmt.Errorf("%s: prepare: %w", w.name, err)
		}
		// Open for every run, released when the whole comparison is over: a route that had to reconnect
		// between its runs would be timed on the reconnect.
		defer teardown()
		sessions = append(sessions, &session{workload: w, write: write})
	}

	stop, err := startCPUProfile(c.cpu)
	if err != nil {
		return err
	}
	defer stop()

	var results []result
	for run := range c.runs {
		// Built before the run is timed and dropped as soon as it is over: see dataset.
		set := dataset(c, run, start)
		// Rotated rather than walked in order. A round leaves the server with another workload's rows to fold
		// away, so the route that goes last in a fixed order pays a backlog the route that goes first never
		// sees -- measured here as 2.31M rows/s for a route run alone and 1.70M for the same route run fourth,
		// against a baseline of 2.34M that always went first. A cyclic shift gives every route every position
		// once across the runs, so the backlog is spread over the comparison instead of landing on one side of
		// it, and the medians say something about the routes rather than about the order they were listed in.
		for k := range sessions {
			if err := sessions[(k+run)%len(sessions)].step(ctx, run, set); err != nil {
				return err
			}
		}
		clear(set)
	}
	for _, s := range sessions {
		r := s.result()
		results = append(results, r)
		fmt.Printf("%-14s %7.2fs  %10d rows/s   runs: %s\n", r.name, r.secs, int64(r.throughput), joinSecs(s.secs))
	}

	base, ok := baseline(results)
	if !ok {
		fmt.Println("\nthe CGO stmt2 baseline did not run, so no ratio is available")
		return nil
	}
	fmt.Printf("\n%-14s %10s %8s %9s  %s\n", "workload", "rows/s", "MB/s", "ratio", "vs cgo-stmt2")
	// Seeded from the first gated result rather than from 1.0, because a route that beats the baseline
	// would otherwise never be recorded and the gate would silently pass on nothing.
	worst := 0.0
	worstName := ""
	for _, r := range results {
		ratio := r.throughput / base.throughput
		if r.gated && (worstName == "" || ratio < worst) {
			worst, worstName = ratio, r.name
		}
		fmt.Printf("%-14s %10.0f %8.2f %8.1f%%  %s\n", r.name, r.throughput,
			mbPerSec(r.throughput), ratio*100, bar(ratio))
	}
	if worstName == "" {
		fmt.Println("\nno workload was held to -min-ratio")
		return nil
	}
	if worst < c.minRatio {
		return fmt.Errorf("%s reached %.1f%% of the CGO stmt2 throughput, under the -min-ratio of %.0f%%",
			worstName, worst*100, c.minRatio*100)
	}
	fmt.Printf("\nthe slowest gated route, %s, runs at %.1f%% of the CGO stmt2 baseline (target %.0f%%)\n",
		worstName, worst*100, c.minRatio*100)
	return nil
}

func (c config) wants(name string) bool {
	if len(c.only) == 0 {
		return true
	}
	for _, d := range c.only {
		if strings.TrimSpace(d) == name {
			return true
		}
	}
	return false
}

func baseline(results []result) (result, bool) {
	for _, r := range results {
		if r.name == "cgo-stmt2" {
			return r, true
		}
	}
	return result{}, false
}

// mbPerSec reports the payload rate rather than the row rate: ts 8 + current 4 + voltage 4 + phase 4,
// which is what a row costs on the wire before the per-table headers. A route that sends fewer, wider
// rows is not faster in any way a caller cares about, and this column is where that shows up.
func mbPerSec(rowsPerSec float64) float64 {
	return rowsPerSec * 20 / (1 << 20)
}

// setup makes the schema every workload writes into, over the SQL route.
func setup(ctx context.Context, c config) error {
	cli, err := td.Open(ctx, td.Config{Endpoints: []string{c.ws}, User: c.user, Password: c.pass,
		App: "td-go-bench"})
	if err != nil {
		return fmt.Errorf("open the adapter at %s: %w", c.ws, err)
	}
	defer cli.Close()
	if !c.keep {
		if _, err := cli.Exec(ctx, "drop database if exists "+c.db); err != nil {
			return fmt.Errorf("drop %s: %w", c.db, err)
		}
	}
	if _, err := cli.Exec(ctx, fmt.Sprintf("create database if not exists %s vgroups %d", c.db, c.vgroups)); err != nil {
		return fmt.Errorf("create %s: %w", c.db, err)
	}
	if err := cli.Use(ctx, c.db); err != nil {
		return fmt.Errorf("use %s: %w", c.db, err)
	}
	// driver-go's benchmark schema: four data columns, an INT tag and a BINARY tag, so the row width
	// and the frame sizes match the numbers that driver publishes.
	if _, err := cli.Exec(ctx, fmt.Sprintf("create stable if not exists %s (ts timestamp, current float,"+
		" voltage int, phase float) tags (group_id int, location binary(24))", c.stable)); err != nil {
		return fmt.Errorf("create stable: %w", err)
	}
	// Give the mnode a moment to hand the vgroups out: a submit that arrives while the first vnodes
	// are still being built is refused rather than queued.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
	}
	return nil
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	m := len(s) / 2
	if len(s)%2 == 1 {
		return s[m]
	}
	return (s[m-1] + s[m]) / 2
}

func joinSecs(v []float64) string {
	out := make([]string, len(v))
	for i, f := range v {
		out[i] = strconv.FormatFloat(f, 'f', 2, 64)
	}
	return strings.Join(out, " ")
}

func bar(ratio float64) string {
	n := int(ratio * 30)
	if n > 30 {
		n = 30
	}
	if n < 0 {
		n = 0
	}
	return strings.Repeat("#", n)
}
