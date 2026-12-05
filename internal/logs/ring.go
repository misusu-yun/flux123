package logs

import (
	"bytes"
	"sync"
)

// RingBuffer 保存最近 N 行标准日志，供 Web 日志窗口实时读取。
type RingBuffer struct {
	mu    sync.Mutex
	lines []string
	max   int
	buf   bytes.Buffer
}

func NewRingBuffer(maxLines int) *RingBuffer {
	if maxLines <= 0 {
		maxLines = 300
	}
	return &RingBuffer{max: maxLines}
}

func (r *RingBuffer) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf.Write(p)
	for {
		line, err := r.buf.ReadString('\n')
		if err != nil {
			// 未遇到换行符，放回缓冲区等待下一次写入
			r.buf.WriteString(line)
			break
		}
		if len(line) > 0 && line[len(line)-1] == '\n' {
			line = line[:len(line)-1]
		}
		if line != "" {
			r.lines = append(r.lines, line)
			if len(r.lines) > r.max {
				r.lines = r.lines[len(r.lines)-r.max:]
			}
		}
	}
	return len(p), nil
}

func (r *RingBuffer) Lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.lines))
	copy(out, r.lines)
	return out
}
