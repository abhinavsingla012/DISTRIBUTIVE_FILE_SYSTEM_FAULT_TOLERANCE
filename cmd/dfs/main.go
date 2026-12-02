// Command dfs is the single binary for every role in the cluster:
//
//	dfs master   ...   run the metadata server
//	dfs datanode ...   run a chunk server
//	dfs put/get/rm/ls/stat/status ...   client operations
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/client"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/datanode"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/master"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

const usage = `dfs - a fault-tolerant distributed file system

Servers:
  dfs master   [-listen :9000] [-data ./data/master] [-replication 3] [-min-replicas 2] ...
  dfs datanode -id dn1 [-listen :9101] [-advertise http://HOST:9101] [-data ./data/dn1] [-master URL] ...

Client (master from -master or $DFS_MASTER, default http://127.0.0.1:9000):
  dfs put    [-f] [-chunk-size 4MiB] [-parallel 8] <local-file> [remote-name]
  dfs get    [-parallel 8] <remote-name> [local-file]
  dfs rm     <remote-name>
  dfs ls     [prefix]
  dfs stat   <remote-name>
  dfs status

Run "dfs <command> -h" for the flags of a command.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	cmds := map[string]func([]string) error{
		"master": runMaster, "datanode": runDataNode,
		"put": runPut, "get": runGet, "rm": runRm, "ls": runLs, "stat": runStat, "status": runStatus,
	}
	fn, ok := cmds[cmd]
	if !ok {
		if cmd != "-h" && cmd != "--help" && cmd != "help" {
			fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		}
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := fn(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "dfs:", err)
		os.Exit(1)
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// serve runs h on addr until ctx is cancelled, then shuts down gracefully.
func serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	}
}

func runMaster(args []string) error {
	fs := flag.NewFlagSet("master", flag.ContinueOnError)
	listen := fs.String("listen", ":9000", "address to listen on")
	data := fs.String("data", "./data/master", "directory for the write-ahead log and snapshots")
	var cfg master.Config
	fs.IntVar(&cfg.Replication, "replication", 3, "target copies of every chunk")
	fs.IntVar(&cfg.MinReplicas, "min-replicas", 2, "copies a write must reach to succeed")
	fs.DurationVar(&cfg.HeartbeatTimeout, "heartbeat-timeout", 10*time.Second, "declare a datanode dead after this much silence")
	fs.DurationVar(&cfg.SafeMode, "safe-mode", 0, "after startup, wait this long for block reports before repairing (default: heartbeat-timeout)")
	fs.DurationVar(&cfg.ReplicationTimeout, "replication-timeout", time.Minute, "reschedule a repair copy not confirmed within this time")
	fs.IntVar(&cfg.MaxReplicationsPerNode, "max-repairs-per-node", 4, "concurrent repair copies per target node")
	fs.IntVar(&cfg.CheckpointEvery, "checkpoint-every", 1000, "snapshot the namespace after this many log records")
	level := fs.String("log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg.DataDir = *data
	cfg.Logger = newLogger(*level)

	m, err := master.New(cfg)
	if err != nil {
		return err
	}
	defer m.Close()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	cfg.Logger.Info("master listening", "addr", ln.Addr().String())
	ctx, cancel := signalContext()
	defer cancel()
	go m.Run(ctx)
	return serve(ctx, ln, m.Handler())
}

func runDataNode(args []string) error {
	fs := flag.NewFlagSet("datanode", flag.ContinueOnError)
	var cfg datanode.Config
	fs.StringVar(&cfg.ID, "id", "", "unique, stable node ID (required)")
	listen := fs.String("listen", ":9101", "address to listen on")
	fs.StringVar(&cfg.Addr, "advertise", "", "URL others use to reach this node (default: http://127.0.0.1:<listen port>)")
	data := fs.String("data", "", "directory for chunks (default ./data/<id>)")
	fs.StringVar(&cfg.MasterURL, "master", envOr("DFS_MASTER", "http://127.0.0.1:9000"), "master URL")
	fs.DurationVar(&cfg.HeartbeatInterval, "heartbeat", 2*time.Second, "heartbeat and block report interval")
	fs.DurationVar(&cfg.ScrubInterval, "scrub-interval", 5*time.Minute, "pause between full checksum scans of the disk (0 disables)")
	fs.IntVar(&cfg.MaxReplications, "max-repairs", 4, "concurrent repair fetches")
	level := fs.String("log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if cfg.ID == "" {
		return errors.New("datanode: -id is required")
	}
	cfg.DataDir = *data
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join("data", cfg.ID)
	}
	cfg.Logger = newLogger(*level)

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	if cfg.Addr == "" {
		cfg.Addr = "http://127.0.0.1:" + strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	}
	d, err := datanode.New(cfg)
	if err != nil {
		ln.Close()
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	go d.Run(ctx)
	return serve(ctx, ln, d.Handler())
}

// ---------------------------------------------------------------------------
// client commands

func clientFlags(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	m := fs.String("master", envOr("DFS_MASTER", "http://127.0.0.1:9000"), "master URL")
	return fs, m
}

func newClient(masterURL string, verbose bool) *client.Client {
	c := client.New(masterURL)
	if verbose {
		c.Logger = newLogger("info")
	}
	return c
}

func runPut(args []string) error {
	fs, m := clientFlags("put")
	overwrite := fs.Bool("f", false, "overwrite an existing file")
	chunk := fs.String("chunk-size", "4MiB", "chunk size (e.g. 1MiB, 64MiB)")
	par := fs.Int("parallel", 8, "concurrent chunk uploads")
	verbose := fs.Bool("v", false, "log retries and failovers")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 || fs.NArg() > 2 {
		return errors.New("usage: dfs put [flags] <local-file> [remote-name]")
	}
	local := fs.Arg(0)
	remote := filepath.Base(local)
	if fs.NArg() == 2 {
		remote = fs.Arg(1)
	}
	cs, err := parseSize(*chunk)
	if err != nil {
		return err
	}
	c := newClient(*m, *verbose)
	c.ChunkSize, c.Parallelism = cs, *par
	ctx, cancel := signalContext()
	defer cancel()
	start := time.Now()
	n, err := c.PutFile(ctx, local, remote, *overwrite)
	if err != nil {
		return err
	}
	fmt.Printf("uploaded %s -> %s (%s in %s, %s)\n", local, remote, human(n), since(start), rate(n, start))
	return nil
}

func runGet(args []string) error {
	fs, m := clientFlags("get")
	par := fs.Int("parallel", 8, "concurrent chunk downloads")
	verbose := fs.Bool("v", false, "log retries and failovers")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 || fs.NArg() > 2 {
		return errors.New("usage: dfs get [flags] <remote-name> [local-file]")
	}
	remote := fs.Arg(0)
	local := filepath.Base(remote)
	if fs.NArg() == 2 {
		local = fs.Arg(1)
	}
	c := newClient(*m, *verbose)
	c.Parallelism = *par
	ctx, cancel := signalContext()
	defer cancel()
	start := time.Now()
	n, err := c.GetFile(ctx, remote, local)
	if err != nil {
		return err
	}
	fmt.Printf("downloaded %s -> %s (%s in %s, %s, all chunks checksum-verified)\n", remote, local, human(n), since(start), rate(n, start))
	return nil
}

func runRm(args []string) error {
	fs, m := clientFlags("rm")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: dfs rm <remote-name>")
	}
	if err := newClient(*m, false).Delete(context.Background(), fs.Arg(0)); err != nil {
		return err
	}
	fmt.Println("deleted", fs.Arg(0))
	return nil
}

func runLs(args []string) error {
	fs, m := clientFlags("ls")
	if err := fs.Parse(args); err != nil {
		return err
	}
	files, err := newClient(*m, false).List(context.Background(), fs.Arg(0))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		fmt.Println("(no files)")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SIZE\tCREATED\tNAME")
	for _, f := range files {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", human(f.Size), f.Created.Local().Format("2006-01-02 15:04:05"), f.Name)
	}
	return tw.Flush()
}

func runStat(args []string) error {
	fs, m := clientFlags("stat")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: dfs stat <remote-name>")
	}
	fi, err := newClient(*m, false).Stat(context.Background(), fs.Arg(0))
	if err != nil {
		return err
	}
	fmt.Printf("name:       %s\nsize:       %s (%d bytes)\nchunk size: %s\nchunks:     %d\ncreated:    %s\n\n",
		fi.Name, human(fi.Size), fi.Size, human(fi.ChunkSize), len(fi.Chunks), fi.Created.Local().Format(time.RFC3339))
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "#\tCHUNK\tSIZE\tCRC32C\tLIVE REPLICAS")
	for i, c := range fi.Chunks {
		ids := make([]string, len(c.Replicas))
		for j, r := range c.Replicas {
			ids[j] = r.ID
		}
		reps := strings.Join(ids, ",")
		if reps == "" {
			reps = "NONE (unavailable)"
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", i, c.ID, human(c.Size), proto.FormatChecksum(c.Checksum), reps)
	}
	return tw.Flush()
}

func runStatus(args []string) error {
	fs, m := clientFlags("status")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st, err := newClient(*m, false).Status(context.Background())
	if err != nil {
		return err
	}
	health := "HEALTHY"
	switch {
	case st.Missing > 0:
		health = "DATA UNAVAILABLE"
	case st.UnderReplicated > 0 || st.PendingReplications > 0:
		health = "DEGRADED (repairing)"
	case st.SafeMode:
		health = "SAFE MODE (collecting block reports)"
	}
	fmt.Printf("cluster:           %s\nreplication:       %d (writes need %d)\nfiles:             %d\nchunks:            %d\nunder-replicated:  %d\nover-replicated:   %d\nmissing:           %d\nrepairs in flight: %d\n\n",
		health, st.Replication, st.MinReplicas, st.Files, st.Chunks, st.UnderReplicated, st.OverReplicated, st.Missing, st.PendingReplications)
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tSTATE\tCHUNKS\tUSED\tLAST HEARTBEAT\tADDR")
	for _, n := range st.Nodes {
		state := "alive"
		if !n.Alive {
			state = "DEAD"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s ago\t%s\n", n.ID, state, n.Chunks, human(n.UsedBytes),
			time.Since(n.LastSeen).Round(100*time.Millisecond), n.Addr)
	}
	return tw.Flush()
}

// ---------------------------------------------------------------------------
// formatting

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func parseSize(s string) (int64, error) {
	units := []struct {
		suffix string
		mul    int64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1}}
	s = strings.TrimSpace(s)
	mul := int64(1)
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			s, mul = strings.TrimSuffix(s, u.suffix), u.mul
			break
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return n * mul, nil
}

func human(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func since(t time.Time) time.Duration { return time.Since(t).Round(time.Millisecond) }

func rate(n int64, start time.Time) string {
	sec := time.Since(start).Seconds()
	if sec <= 0 {
		return "-"
	}
	return human(int64(float64(n)/sec)) + "/s"
}
