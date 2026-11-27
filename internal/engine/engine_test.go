package engine

import "testing"

func TestClassifyStackUsesStateLine(t *testing.T) {
	cases := []struct {
		name      string
		stateLine string
		frames    []string
		want      string
	}{
		{
			name:      "async channel send backpressure",
			stateLine: "goroutine 22 [chan send]:",
			frames: []string{
				"logsim/internal/logio.(*AsyncLogger).Log(...)",
				"logsim/internal/workload.(*Workload).handleOne(...)",
			},
			want: "channel_send_blocked",
		},
		{
			name:      "locked logger mutex convoy",
			stateLine: "goroutine 5 [semacquire]:",
			frames: []string{
				"sync.runtime_SemacquireMutex(...)",
				"logsim/internal/logio.(*LockedLogger).Log(...)",
			},
			want: "mutex_lock_wait",
		},
		{
			name:      "stdout pipe full",
			stateLine: "goroutine 9 [select]:",
			frames: []string{
				"internal/poll.runtime_pollWait(...)",
				"os.(*File).Write(...)",
				"logsim/internal/logio.(*StdoutLogger).Log(...)",
			},
			want: "pipe_or_file_write",
		},
		{
			name:      "disk device write not mistaken for logger lock",
			stateLine: "goroutine 3 [semacquire]:",
			frames: []string{
				"sync.runtime_SemacquireMutex(...)",
				"sync.(*Mutex).Lock(...)",
				"logsim/internal/disk.(*Disk).Write(...)",
			},
			want: "disk_write",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyStack(tc.stateLine, tc.frames)
			if got != tc.want {
				t.Fatalf("classifyStack = %q, want %q", got, tc.want)
			}
		})
	}
}
