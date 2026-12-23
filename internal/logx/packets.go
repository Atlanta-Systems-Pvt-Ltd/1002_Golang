package logx

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Packets struct {
	Root string
	mu   sync.Mutex
}

func (p *Packets) Append(now time.Time, name, body string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	path := filepath.Join(p.Root, now.Format("02012006"), filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(file, "%s\n%s\n", now.Format("2006-01-02 15:04:05.000"), body)
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}
