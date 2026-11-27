// Package crash runs the real-process crash experiment: the service is
// launched as a child process, sent SIGKILL at a fixed time (no deferred
// handlers, no flushes — a true kill -9), and log loss is measured by
// counting complete lines that reached a real file before death against the
// sequence numbers the child reported on a separate accounting pipe.
package crash

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"logsim/internal/logio"
	"logsim/internal/workload"
)

type Config struct {
	Binary        string
	Profile       workload.Profile
	Mode          logio.Mode
	Policy        logio.FullPolicy
	QueueCapacity int
	FlushBytes    int
	KillAt        time.Duration
	WorkDir       string
}

type Result struct {
	Mode         string  `json:"mode"`
	Policy       string  `json:"policy"`
	Profile      string  `json:"profile"`
	Attempted    int64   `json:"attempted"`
	Durable      int64   `json:"durable"`
	Lost         int64   `json:"lost"`
	LossFraction float64 `json:"loss_fraction"`
	ExitSignal   string  `json:"exit_signal"`
	KilledAtMS   int64   `json:"killed_at_ms"`
}

// Run forks the crash-server child, watches its accounting pipe, kills it and
// counts durable lines.
func Run(cfg Config) (Result, error) {
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return Result{}, err
	}
	accR, accW, err := os.Pipe()
	if err != nil {
		return Result{}, err
	}
	defer accR.Close()

	logPath := filepath.Join(cfg.WorkDir, "app.log")
	// The child runs with cmd.Dir set to WorkDir, so any relative --log-file
	// would resolve a second time inside that directory and fail. Hand it an
	// absolute path.
	if abs, err := filepath.Abs(logPath); err == nil {
		logPath = abs
	}
	args := []string{"crash-server",
		"--mode", string(cfg.Mode),
		"--policy", string(cfg.Policy),
		"--queue", strconv.Itoa(cfg.QueueCapacity),
		"--flush", strconv.Itoa(cfg.FlushBytes),
		"--profile", cfg.Profile.Name,
		"--concurrency", strconv.Itoa(cfg.Profile.Concurrency),
		"--logs-per-req", strconv.Itoa(cfg.Profile.LogsPerReq),
		"--log-size", strconv.Itoa(cfg.Profile.LogSize),
		"--log-file", logPath,
		"--account-fd", "3",
	}
	cmd := exec.Command(cfg.Binary, args...)
	cmd.ExtraFiles = []*os.File{accW}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Dir = cfg.WorkDir

	// drain the accounting pipe concurrently so it never blocks the child
	attemptedCh := make(chan int64)
	go func() {
		var maxSeq int64
		sc := bufio.NewScanner(accR)
		sc.Buffer(make([]byte, 0, 1<<20), 1<<22)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "ATTEMPT ") {
				continue
			}
			n, err := strconv.ParseInt(strings.TrimPrefix(line, "ATTEMPT "), 10, 64)
			if err == nil && n > maxSeq {
				maxSeq = n
			}
		}
		attemptedCh <- maxSeq
	}()

	start := time.Now()
	if err := cmd.Start(); err != nil {
		accW.Close()
		return Result{}, err
	}
	accW.Close() // parent only keeps the read end

	killTimer := time.AfterFunc(cfg.KillAt, func() {
		_ = cmd.Process.Kill()
	})
	err = cmd.Wait()
	killTimer.Stop()
	killedAt := time.Since(start)
	attempted := <-attemptedCh

	sig := "unknown"
	if ee, ok := err.(*exec.ExitError); ok {
		sig = ee.ProcessState.String()
	} else if err == nil {
		sig = "exited"
	}

	durable := countLines(logPath)
	res := Result{
		Mode:       string(cfg.Mode),
		Policy:     string(cfg.Policy),
		Profile:    cfg.Profile.Name,
		Attempted:  attempted,
		Durable:    durable,
		Lost:       attempted - durable,
		ExitSignal: sig,
		KilledAtMS: killedAt.Milliseconds(),
	}
	if attempted > 0 {
		res.LossFraction = float64(res.Lost) / float64(attempted)
	}
	return res, nil
}

func countLines(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	var lines int64
	buf := make([]byte, 64*1024)
	var prev byte
	for {
		n, err := f.Read(buf)
		for i := 0; i < n; i++ {
			if buf[i] == '\n' {
				lines++
			}
			prev = buf[i]
		}
		if err != nil {
			break
		}
	}
	// file truncated mid-line: a final partial line without '\n' was not
	// durably written as a complete log entry
	_ = prev
	return lines
}

// CrashServer is the child-process entrypoint. It runs the business workload
// and writes an "ATTEMPT n" accounting record for every log line *before*
// handing it to the logger, so after SIGKILL the parent knows exactly how
// many lines were attempted vs. how many reached the file.
func CrashServer(args ServerArgs) error {
	return runServer(args)
}

type ServerArgs struct {
	Mode          logio.Mode
	Policy        logio.FullPolicy
	QueueCapacity int
	FlushBytes    int
	Profile       workload.Profile
	LogFile       string
	AccountFile   *os.File // fd 3
	StopAfter     time.Duration
}

func runServer(args ServerArgs) error {
	ctx, cancel := context.WithTimeout(context.Background(), args.StopAfter)
	defer cancel()

	d, err := openCrashDisk(args.LogFile)
	if err != nil {
		return fmt.Errorf("disk: %w", err)
	}
	logger, err := buildCrashLogger(args, d)
	if err != nil {
		return err
	}
	defer logger.Close(time.Second)

	reg := newRegistry()
	wrap := &accountingLogger{inner: logger, account: args.AccountFile}
	wl2 := workload.New(args.Profile, wrap, reg)
	wl2.Run(ctx, time.Now(), time.Now().Add(args.StopAfter))
	return nil
}
