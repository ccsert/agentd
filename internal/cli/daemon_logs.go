package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"github.com/spf13/cobra"
)

func newDaemonLogsCmd(flags *globalFlags) *cobra.Command {
	var lines int
	var follow bool
	cmd := &cobra.Command{
		Use: "logs", Short: "Tail the profile's daemon log file",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if lines < 0 {
				return errors.New("--lines must be non-negative")
			}
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			encoder := json.NewEncoder(out)
			emit := func(line string) error {
				if text, ok := strings.CutSuffix(line, "\r\n"); ok {
					line = text
				} else {
					line = strings.TrimSuffix(line, "\n")
				}
				if flags.jsonOut {
					return encoder.Encode(daemonLogLine{Line: line})
				}
				_, err := fmt.Fprintln(out, line)
				return err
			}
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			return readDaemonLog(ctx, cfg.EffectiveLogFilePath(), lines, follow, emit)
		},
	}
	cmd.Flags().IntVarP(&lines, "lines", "n", 100, "number of recent lines to print (0 starts at the end)")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "follow new log lines")
	return cmd
}

type daemonLogLine struct {
	Line string `json:"line"`
}

func readDaemonLog(ctx context.Context, path string, lines int, follow bool, emit func(string) error) error {
	file, info, err := openDaemonLog(path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("daemon log file %q does not exist yet", path)
	}
	if err != nil {
		return fmt.Errorf("open daemon log %q: %w", path, err)
	}
	cursor := logCursor{file: file, offset: info.Size()}
	defer func() { cursor.file.Close() }()
	if follow {
		cursor.marker, err = readLogMarker(file, cursor.offset)
		if err != nil {
			return fmt.Errorf("read daemon log %q: %w", path, err)
		}
	}
	if err := tailDaemonLog(io.NewSectionReader(file, 0, cursor.offset), lines, emit); err != nil {
		return fmt.Errorf("tail daemon log %q: %w", path, err)
	}
	if !follow {
		return nil
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := cursor.poll(path, emit); err != nil {
				return fmt.Errorf("follow daemon log %q: %w", path, err)
			}
		}
	}
}

func openDaemonLog(path string) (*os.File, os.FileInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%q is not a regular file", path)
	}
	file, err := openLogForRead(path)
	if err != nil {
		return nil, nil, err
	}
	info, err = file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	return file, info, nil
}

func tailDaemonLog(src io.Reader, lines int, emit func(string) error) error {
	if lines == 0 {
		return nil
	}
	window := make([]string, 0, min(lines, 1024))
	next := 0
	reader := bufio.NewReader(src)
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			if len(window) < lines {
				window = append(window, line)
			} else {
				window[next] = line
				next = (next + 1) % lines
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	for i := range window {
		if err := emit(window[(next+i)%len(window)]); err != nil {
			return err
		}
	}
	return nil
}

type logCursor struct {
	file    *os.File
	offset  int64
	marker  []byte
	pending bytes.Buffer
}

func (c *logCursor) poll(path string, emit func(string) error) error {
	current, err := c.file.Stat()
	if err != nil {
		return err
	}
	// Drain the old descriptor before switching to a replacement.
	if err := c.read(current.Size(), emit); err != nil {
		return err
	}
	next, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || os.SameFile(current, next) {
		return err
	}
	file, info, err := openDaemonLog(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := c.flush(emit); err != nil {
		file.Close()
		return err
	}
	c.file.Close()
	c.file, c.offset, c.marker = file, 0, nil
	return c.read(info.Size(), emit)
}

const logMarkerBytes = 64

func (c *logCursor) read(size int64, emit func(string) error) error {
	if c.offset > 0 {
		marker, err := readLogMarker(c.file, c.offset)
		if err != nil {
			return err
		}
		if size < c.offset || !bytes.Equal(marker, c.marker) {
			if err := c.flush(emit); err != nil {
				return err
			}
			c.offset, c.marker = 0, nil
		}
	}
	if size == c.offset {
		return nil
	}
	reader := bufio.NewReader(io.NewSectionReader(c.file, c.offset, size-c.offset))
	for {
		part, err := reader.ReadSlice('\n')
		c.offset += int64(len(part))
		c.pending.Write(part)
		c.appendMarker(part)
		switch {
		case err == nil:
			if err := c.flush(emit); err != nil {
				return err
			}
		case errors.Is(err, io.EOF):
			return nil
		case !errors.Is(err, bufio.ErrBufferFull):
			return err
		}
	}
}

func (c *logCursor) appendMarker(part []byte) {
	if len(part) == 0 {
		return
	}
	if len(part) >= logMarkerBytes {
		c.marker = append(c.marker[:0], part[len(part)-logMarkerBytes:]...)
		return
	}
	if keep := logMarkerBytes - len(part); len(c.marker) > keep {
		copy(c.marker, c.marker[len(c.marker)-keep:])
		c.marker = c.marker[:keep]
	}
	c.marker = append(c.marker, part...)
}

func (c *logCursor) flush(emit func(string) error) error {
	if c.pending.Len() == 0 {
		return nil
	}
	err := emit(c.pending.String())
	c.pending.Reset()
	return err
}

// Compare the end of the already-read region to detect in-place truncation
// even when the replacement grew past the old offset between polls.
func readLogMarker(file *os.File, offset int64) ([]byte, error) {
	marker := make([]byte, min(offset, logMarkerBytes))
	n, err := file.ReadAt(marker, offset-int64(len(marker)))
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return marker[:n], err
}
