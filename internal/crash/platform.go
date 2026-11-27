package crash

import (
	"os"
	"time"
)

const millisec = time.Millisecond

func stdoutFile() *os.File { return os.Stdout }
