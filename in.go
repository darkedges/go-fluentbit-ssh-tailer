package main

/*
#cgo CFLAGS: -O2
#include <stdlib.h>
*/
import "C"

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/fluent/fluent-bit-go/input"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// ---------------------- Plugin Configuration ----------------------

type config struct {
	Address         string
	SSHPort         int
	Username        string
	Password        string
	KeyFile         string
	KnownHosts      string
	RemotePath      string   // Single path (legacy)
	RemotePaths     []string // Multiple paths with glob support
	PollInterval    time.Duration
	ReadChunkBytes  int
	Encoding        string
	KeepaliveSecs   int
	StartPosition   string        // "tail" or "head"
	StateDir        string        // directory to store state files for multiple files
	Tag             string        // Base tag for output records
	TagPrefix       string        // Prefix for per-file tags (e.g., "ssh.")
	UseFilePath     bool          // Include file path in tag for routing
	ConnectTimeout  time.Duration // SSH connection timeout
	MaxReconnectSec int           // Maximum reconnect backoff in seconds
	UseInotify      bool          // Use remote file watching instead of polling
	PoolMaxConns    int           // Max SSH connections in pool
	PoolIdleTimeout time.Duration // Idle connection timeout
	PoolEnabled     bool          // Enable connection pooling
}

// ---------------------- Runtime State ----------------------

// fileTracker tracks state for a single file
type fileTracker struct {
	path          string
	offset        int64
	lastMtime     time.Time
	lastSize      int64
	lineBuffer    bytes.Buffer
	stateFile     string
	watcherActive bool // true if inotify watcher is active
}

// connectionPool manages reusable SSH connections
type connectionPool struct {
	conf      config
	mu        sync.Mutex
	conns     []*pooledConn
	maxConns  int
	idleTimer time.Duration
}

type pooledConn struct {
	sshClient  *ssh.Client
	sftpClient *sftp.Client
	inUse      bool
	lastUsed   time.Time
	created    time.Time
}

// logLine represents a log line with metadata for routing
type logLine struct {
	data   []byte
	path   string
	offset int64
}

type tailer struct {
	conf          config
	pool          *connectionPool // connection pool (if enabled)
	sshClient     *ssh.Client     // direct connection (if pool disabled)
	sftpClient    *sftp.Client    // direct connection (if pool disabled)
	files         map[string]*fileTracker
	filesMu       sync.RWMutex
	outCh         chan *logLine
	errCh         chan error
	stopCh        chan struct{}
	connectedAt   time.Time
	reconnectBack time.Duration
	mu            sync.RWMutex // protects connection state
	ctx           context.Context
	cancel        context.CancelFunc
	linePool      *sync.Pool  // reuse line byte slices
	watcherCh     chan string // inotify notifications
}

// Global instance note:
// fluent-bit-go input API doesn't expose per-instance context setters/getters,
// so we keep a single plugin context here, matching the common example pattern.
var (
	g  *tailer
	gm sync.RWMutex // protects global g access
)

// ---------------------- Connection Pool ----------------------

func newConnectionPool(conf config, ctx context.Context) *connectionPool {
	pool := &connectionPool{
		conf:      conf,
		conns:     make([]*pooledConn, 0, conf.PoolMaxConns),
		maxConns:  conf.PoolMaxConns,
		idleTimer: conf.PoolIdleTimeout,
	}

	// Start cleanup goroutine
	go pool.cleanupIdle(ctx)

	return pool
}

func (p *connectionPool) get(ctx context.Context) (*pooledConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Look for idle connection
	for _, conn := range p.conns {
		if !conn.inUse && conn.sshClient != nil {
			// Verify connection is still alive
			if time.Since(conn.lastUsed) < p.idleTimer {
				conn.inUse = true
				conn.lastUsed = time.Now()
				return conn, nil
			}
			// Connection too old, close it
			_ = conn.close()
		}
	}

	// Create new connection if under limit
	if len(p.conns) < p.maxConns {
		conn, err := p.createConnection(ctx)
		if err != nil {
			return nil, err
		}
		p.conns = append(p.conns, conn)
		return conn, nil
	}

	return nil, errors.New("connection pool exhausted")
}

func (p *connectionPool) put(conn *pooledConn) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if conn != nil {
		conn.inUse = false
		conn.lastUsed = time.Now()
	}
}

func (p *connectionPool) createConnection(ctx context.Context) (*pooledConn, error) {
	cfg, err := buildSSHConfig(p.conf)
	if err != nil {
		return nil, fmt.Errorf("build ssh config: %w", err)
	}

	addr := p.conf.Address
	port := p.conf.SSHPort
	if port <= 0 {
		port = 22
	}

	connectCtx, cancel := context.WithTimeout(ctx, p.conf.ConnectTimeout)
	defer cancel()

	dialErr := make(chan error, 1)
	var sshClient *ssh.Client

	go func() {
		var err error
		sshClient, err = ssh.Dial("tcp", fmt.Sprintf("%s:%d", addr, port), cfg)
		dialErr <- err
	}()

	select {
	case <-connectCtx.Done():
		return nil, fmt.Errorf("ssh dial timeout after %v", p.conf.ConnectTimeout)
	case err := <-dialErr:
		if err != nil {
			return nil, fmt.Errorf("ssh dial: %w", err)
		}
	}

	sftpClient, err := sftp.NewClient(sshClient)
	if err != nil {
		_ = sshClient.Close()
		return nil, fmt.Errorf("sftp open: %w", err)
	}

	conn := &pooledConn{
		sshClient:  sshClient,
		sftpClient: sftpClient,
		inUse:      true,
		lastUsed:   time.Now(),
		created:    time.Now(),
	}

	return conn, nil
}

func (p *connectionPool) cleanupIdle(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.mu.Lock()
			newConns := make([]*pooledConn, 0, len(p.conns))
			for _, conn := range p.conns {
				if !conn.inUse && time.Since(conn.lastUsed) > p.idleTimer {
					_ = conn.close()
				} else {
					newConns = append(newConns, conn)
				}
			}
			p.conns = newConns
			p.mu.Unlock()
		}
	}
}

func (p *connectionPool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, conn := range p.conns {
		_ = conn.close()
	}
	p.conns = nil
}

func (pc *pooledConn) close() error {
	if pc.sftpClient != nil {
		_ = pc.sftpClient.Close()
		pc.sftpClient = nil
	}
	if pc.sshClient != nil {
		_ = pc.sshClient.Close()
		pc.sshClient = nil
	}
	return nil
}

// ---------------------- SSH/SFTP Helpers ----------------------

func buildSSHConfig(c config) (*ssh.ClientConfig, error) {
	auths := []ssh.AuthMethod{}

	// Prefer key-based auth over password
	if c.KeyFile != "" {
		key, err := os.ReadFile(c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("read key_file: %w", err)
		}
		signer, err := ssh.ParsePrivateKey(key)
		if err != nil {
			return nil, fmt.Errorf("parse key_file: %w", err)
		}
		auths = append(auths, ssh.PublicKeys(signer))
	}
	if c.Password != "" {
		auths = append(auths, ssh.Password(c.Password))
	}
	if len(auths) == 0 {
		return nil, errors.New("no auth method (password or key_file) provided")
	}

	cb := ssh.InsecureIgnoreHostKey()
	if c.KnownHosts != "" {
		kh, err := knownhosts.New(c.KnownHosts)
		if err != nil {
			return nil, fmt.Errorf("known_hosts: %w", err)
		}
		cb = kh
	}

	cfg := &ssh.ClientConfig{
		User:            c.Username,
		Auth:            auths,
		HostKeyCallback: cb,
		Timeout:         c.ConnectTimeout,
	}

	// Configure keepalive if specified
	if c.KeepaliveSecs > 0 {
		cfg.ClientVersion = "SSH-2.0-FluentBit-Tailer"
		// Note: golang.org/x/crypto/ssh doesn't expose keepalive directly
		// We'll handle this at the connection level
	}

	return cfg, nil
}

// ---------------------- Multi-File Support ----------------------

// discoverFiles finds all files matching the configured patterns
func (t *tailer) discoverFiles() ([]string, error) {
	var client *sftp.Client

	if t.conf.PoolEnabled && t.pool != nil {
		conn, err := t.pool.get(t.ctx)
		if err != nil {
			return nil, fmt.Errorf("get connection from pool: %w", err)
		}
		defer t.pool.put(conn)
		client = conn.sftpClient
	} else {
		t.mu.RLock()
		client = t.sftpClient
		t.mu.RUnlock()
	}

	if client == nil {
		return nil, errors.New("sftp not connected")
	}

	paths := t.conf.RemotePaths
	if len(paths) == 0 && t.conf.RemotePath != "" {
		paths = []string{t.conf.RemotePath}
	}

	var allFiles []string
	seen := make(map[string]bool)

	for _, pattern := range paths {
		files, err := t.glob(client, pattern)
		if err != nil {
			t.logError(fmt.Errorf("glob %s: %w", pattern, err))
			continue
		}

		for _, file := range files {
			if !seen[file] {
				seen[file] = true
				allFiles = append(allFiles, file)
			}
		}
	}

	return allFiles, nil
}

// glob implements remote glob pattern matching
func (t *tailer) glob(client *sftp.Client, pattern string) ([]string, error) {
	// If no wildcards, just return the path
	if !strings.ContainsAny(pattern, "*?[]") {
		// Check if file exists
		if _, err := client.Stat(pattern); err != nil {
			return nil, err
		}
		return []string{pattern}, nil
	}

	// Parse directory and pattern
	dir := filepath.Dir(pattern)
	base := filepath.Base(pattern)

	// List directory
	entries, err := client.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read dir %s: %w", dir, err)
	}

	var matches []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		matched, err := filepath.Match(base, entry.Name())
		if err != nil {
			continue
		}

		if matched {
			fullPath := filepath.Join(dir, entry.Name())
			// Normalize path separators for remote system (usually Unix)
			fullPath = strings.ReplaceAll(fullPath, "\\", "/")
			matches = append(matches, fullPath)
		}
	}

	return matches, nil
}

// getOrCreateTracker returns a file tracker for the given path
func (t *tailer) getOrCreateTracker(path string) *fileTracker {
	t.filesMu.Lock()
	defer t.filesMu.Unlock()

	if tracker, exists := t.files[path]; exists {
		return tracker
	}

	// Create new tracker
	stateFile := ""
	if t.conf.StateDir != "" {
		// Generate unique state filename from path
		safeName := strings.ReplaceAll(path, "/", "_")
		safeName = strings.ReplaceAll(safeName, "\\", "_")
		safeName = strings.ReplaceAll(safeName, ":", "_")
		stateFile = filepath.Join(t.conf.StateDir, safeName+".offset")
	}

	tracker := &fileTracker{
		path:      path,
		stateFile: stateFile,
	}

	// Restore offset from state file
	if stateFile != "" {
		if err := t.restoreTrackerOffset(tracker); err != nil {
			t.logError(fmt.Errorf("restore offset for %s: %w", path, err))
		}
	}

	t.files[path] = tracker
	return tracker
}

func (t *tailer) restoreTrackerOffset(tracker *fileTracker) error {
	if tracker.stateFile == "" {
		return nil
	}

	b, err := os.ReadFile(tracker.stateFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read state file: %w", err)
	}

	off, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return fmt.Errorf("parse offset: %w", err)
	}

	if off < 0 {
		return fmt.Errorf("invalid offset %d", off)
	}

	tracker.offset = off
	return nil
}

func (t *tailer) persistTrackerOffset(tracker *fileTracker) error {
	if tracker.stateFile == "" {
		return nil
	}

	tmp := tracker.stateFile + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}

	if _, err := fmt.Fprintf(f, "%d\n", tracker.offset); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write temp state file: %w", err)
	}

	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("sync temp state file: %w", err)
	}

	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close temp state file: %w", err)
	}

	if err := os.Rename(tmp, tracker.stateFile); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename state file: %w", err)
	}

	return nil
}

func (t *tailer) connect() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Clean up existing connections
	t.disconnectLocked()

	cfg, err := buildSSHConfig(t.conf)
	if err != nil {
		return fmt.Errorf("build ssh config: %w", err)
	}

	addr := t.conf.Address
	port := t.conf.SSHPort
	if port <= 0 {
		port = 22
	}

	// Use context with timeout for connection
	connectCtx, cancel := context.WithTimeout(t.ctx, t.conf.ConnectTimeout)
	defer cancel()

	dialErr := make(chan error, 1)
	var conn *ssh.Client

	go func() {
		var err error
		conn, err = ssh.Dial("tcp", fmt.Sprintf("%s:%d", addr, port), cfg)
		dialErr <- err
	}()

	select {
	case <-connectCtx.Done():
		return fmt.Errorf("ssh dial timeout after %v", t.conf.ConnectTimeout)
	case err := <-dialErr:
		if err != nil {
			return fmt.Errorf("ssh dial: %w", err)
		}
	}

	t.sshClient = conn
	t.connectedAt = time.Now()

	// Start keepalive goroutine if configured
	if t.conf.KeepaliveSecs > 0 {
		go t.keepalive()
	}

	// Open SFTP with proper error cleanup
	// Use default MaxPacket (32KB) for maximum compatibility
	s, err := sftp.NewClient(conn)
	if err != nil {
		_ = conn.Close()
		t.sshClient = nil
		return fmt.Errorf("sftp open: %w", err)
	}
	t.sftpClient = s

	return nil
}

func (t *tailer) keepalive() {
	ticker := time.NewTicker(time.Duration(t.conf.KeepaliveSecs) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			t.mu.RLock()
			client := t.sshClient
			t.mu.RUnlock()

			if client != nil {
				// Send keepalive by requesting a response
				_, _, err := client.SendRequest("keepalive@openssh.com", true, nil)
				if err != nil {
					// Keepalive failed, connection likely dead
					t.disconnect()
					return
				}
			} else {
				return
			}
		}
	}
}

// ---------------------- Inotify-like File Watching ----------------------

// startInotifyWatcher sets up remote file watching using inotifywait over SSH
func (t *tailer) startInotifyWatcher(paths []string) error {
	if !t.conf.UseInotify {
		return nil
	}

	var client *ssh.Client
	if t.conf.PoolEnabled && t.pool != nil {
		conn, err := t.pool.get(t.ctx)
		if err != nil {
			return fmt.Errorf("get connection from pool: %w", err)
		}
		// Keep this connection for the watcher
		client = conn.sshClient
	} else {
		t.mu.RLock()
		client = t.sshClient
		t.mu.RUnlock()
	}

	if client == nil {
		return errors.New("ssh not connected")
	}

	// Check if inotifywait is available
	session, err := client.NewSession()
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}

	checkCmd := "command -v inotifywait > /dev/null 2>&1"
	if err := session.Run(checkCmd); err != nil {
		session.Close()
		t.logError(fmt.Errorf("inotifywait not available on remote host, falling back to polling"))
		return nil
	}
	session.Close()

	// Start inotify watcher for each path
	for _, path := range paths {
		go t.watchFile(client, path)
	}

	return nil
}

func (t *tailer) watchFile(client *ssh.Client, path string) {
	session, err := client.NewSession()
	if err != nil {
		t.logError(fmt.Errorf("create watch session for %s: %w", path, err))
		return
	}
	defer session.Close()

	// Use inotifywait to monitor for modifications
	// -m: monitor continuously
	// -e modify,move_self,delete_self: events to watch
	// -q: quiet mode
	cmd := fmt.Sprintf("inotifywait -m -e modify -e move_self -e delete_self -q '%s' 2>/dev/null", path)

	stdout, err := session.StdoutPipe()
	if err != nil {
		t.logError(fmt.Errorf("get stdout for %s: %w", path, err))
		return
	}

	if err := session.Start(cmd); err != nil {
		t.logError(fmt.Errorf("start inotifywait for %s: %w", path, err))
		return
	}

	scanner := bufio.NewScanner(stdout)
	for {
		select {
		case <-t.ctx.Done():
			_ = session.Signal(ssh.SIGTERM)
			return
		default:
			if scanner.Scan() {
				// File changed, notify
				select {
				case t.watcherCh <- path:
				default:
					// Channel full, notification dropped but next poll will catch it
				}
			} else {
				if err := scanner.Err(); err != nil {
					t.logError(fmt.Errorf("inotify scanner error for %s: %w", path, err))
				}
				// Watcher stopped, exit
				return
			}
		}
	}
}

// ---------------------- Tail Logic (background goroutine) ----------------------

func (t *tailer) statRemoteFile(path string) (size int64, mtime time.Time, err error) {
	var client *sftp.Client

	if t.conf.PoolEnabled && t.pool != nil {
		conn, err := t.pool.get(t.ctx)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("get connection from pool: %w", err)
		}
		defer t.pool.put(conn)
		client = conn.sftpClient
	} else {
		t.mu.RLock()
		client = t.sftpClient
		t.mu.RUnlock()
	}

	if client == nil {
		return 0, time.Time{}, errors.New("sftp not connected")
	}

	fi, err := client.Stat(path)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("stat %s: %w", path, err)
	}

	return fi.Size(), fi.ModTime(), nil
}

// Legacy function for backward compatibility
func (t *tailer) statRemote() (size int64, mtime time.Time, err error) {
	t.mu.RLock()
	client := t.sftpClient
	t.mu.RUnlock()

	if client == nil {
		return 0, time.Time{}, errors.New("sftp not connected")
	}

	fi, err := client.Stat(t.conf.RemotePath)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("stat %s: %w", t.conf.RemotePath, err)
	}

	return fi.Size(), fi.ModTime(), nil
}

// Legacy function for backward compatibility
func (t *tailer) detectRotationOrTrunc(curSize int64, curMtime time.Time) bool {
	path := t.conf.RemotePath
	tracker := t.getOrCreateTracker(path)
	return t.detectRotationOrTruncForTracker(tracker, curSize, curMtime)
}

// readDeltaForFile reads new data from a specific file
func (t *tailer) readDeltaForFile(path string, tracker *fileTracker, curSize int64) error {
	var client *sftp.Client

	if t.conf.PoolEnabled && t.pool != nil {
		conn, err := t.pool.get(t.ctx)
		if err != nil {
			return fmt.Errorf("get connection from pool: %w", err)
		}
		defer t.pool.put(conn)
		client = conn.sftpClient
	} else {
		t.mu.RLock()
		client = t.sftpClient
		t.mu.RUnlock()
	}

	if client == nil {
		return errors.New("sftp not connected")
	}
	if curSize <= tracker.offset {
		return nil
	}

	f, err := client.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	// Seek to current offset
	if _, err := f.Seek(tracker.offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek to %d: %w", tracker.offset, err)
	}

	toRead := curSize - tracker.offset
	chunkSize := int64(t.conf.ReadChunkBytes)
	buf := make([]byte, chunkSize) // Allocate once, reuse

	// Use buffered reader for better performance
	reader := bufio.NewReaderSize(f, int(chunkSize))

	for toRead > 0 {
		// Read up to buffer capacity
		readSize := int(minInt64(toRead, chunkSize))
		n, rErr := reader.Read(buf[:readSize])

		if n > 0 {
			tracker.offset += int64(n)
			toRead -= int64(n)
			tracker.lineBuffer.Write(buf[:n])

			// Flush complete lines from this file
			t.flushLinesFromTracker(tracker, path)
		}

		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				break
			}
			return fmt.Errorf("read at offset %d: %w", tracker.offset, rErr)
		}
	}
	return nil
}

// Legacy function for backward compatibility
func (t *tailer) readDelta(curSize int64) error {
	// Use legacy single-file path
	path := t.conf.RemotePath
	tracker := t.getOrCreateTracker(path)
	return t.readDeltaForFile(path, tracker, curSize)
}

func (t *tailer) flushLinesFromTracker(tracker *fileTracker, path string) {
	for {
		line, has := t.readLineFromTracker(tracker)
		if !has {
			break
		}

		// Create log line with metadata for routing
		logLine := &logLine{
			data:   line,
			path:   path,
			offset: tracker.offset,
		}

		// Non-blocking send with backpressure handling
		select {
		case t.outCh <- logLine:
		case <-t.ctx.Done():
			// Plugin is shutting down, recycle line
			if t.linePool != nil {
				t.linePool.Put(&line)
			}
			return
		default:
			// Channel full - apply backpressure by blocking
			select {
			case t.outCh <- logLine:
			case <-t.ctx.Done():
				if t.linePool != nil {
					t.linePool.Put(&line)
				}
				return
			}
		}
	}
}

type lineRecord struct {
	data []byte
	path string
}

func (t *tailer) readLineFromTracker(tracker *fileTracker) ([]byte, bool) {
	data := tracker.lineBuffer.Bytes()
	idx := bytes.IndexByte(data, '\n')
	if idx < 0 {
		return nil, false
	}

	// Get line from pool if available
	var line []byte
	if t.linePool != nil {
		if pooled := t.linePool.Get(); pooled != nil {
			line = *(pooled.(*[]byte))
		}
	}

	// Ensure capacity
	if cap(line) < idx {
		line = make([]byte, idx)
	} else {
		line = line[:idx]
	}

	copy(line, data[:idx])
	tracker.lineBuffer.Next(idx + 1) // drop line + '\n'
	return line, true
}

// Legacy functions for backward compatibility
func (t *tailer) flushLines() {
	path := t.conf.RemotePath
	tracker := t.getOrCreateTracker(path)
	t.flushLinesFromTracker(tracker, path)
}

func (t *tailer) readLineOptimized() ([]byte, bool) {
	path := t.conf.RemotePath
	tracker := t.getOrCreateTracker(path)
	return t.readLineFromTracker(tracker)
}

func (t *tailer) run() {
	t.reconnectBack = 2 * time.Second
	maxReconnect := time.Duration(t.conf.MaxReconnectSec) * time.Second
	if maxReconnect == 0 {
		maxReconnect = 60 * time.Second
	}

	ticker := time.NewTicker(t.conf.PollInterval)
	defer ticker.Stop()

	var consecutiveErrors int
	var discoveredFiles []string

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-t.stopCh:
			return
		case changedPath := <-t.watcherCh:
			// File changed via inotify, process immediately
			t.processFile(changedPath, &consecutiveErrors, maxReconnect)
		case <-ticker.C:
			// Check if we need to connect (or use pool)
			needsConnect := false
			if !t.conf.PoolEnabled {
				t.mu.RLock()
				needsConnect = t.sftpClient == nil || t.sshClient == nil
				t.mu.RUnlock()
			} else if t.pool == nil {
				needsConnect = true
			}

			if needsConnect {
				if t.conf.PoolEnabled {
					// Initialize pool
					if t.pool == nil {
						t.pool = newConnectionPool(t.conf, t.ctx)
					}
				} else {
					// Direct connection
					if err := t.connect(); err != nil {
						t.logError(fmt.Errorf("connect: %w", err))
						consecutiveErrors++
						t.backoff(consecutiveErrors, maxReconnect)
						continue
					}
				}
				consecutiveErrors = 0
			}

			// Discover files matching patterns
			files, err := t.discoverFiles()
			if err != nil {
				t.logError(fmt.Errorf("discover files: %w", err))
				consecutiveErrors++
				t.backoff(consecutiveErrors, maxReconnect)
				continue
			}

			// Start inotify watchers for new files
			if t.conf.UseInotify {
				newFiles := []string{}
				for _, f := range files {
					isNew := true
					for _, old := range discoveredFiles {
						if f == old {
							isNew = false
							break
						}
					}
					if isNew {
						newFiles = append(newFiles, f)
					}
				}
				if len(newFiles) > 0 {
					if err := t.startInotifyWatcher(newFiles); err != nil {
						t.logError(fmt.Errorf("start inotify: %w", err))
					}
				}
			}
			discoveredFiles = files

			// Process each file
			for _, path := range files {
				t.processFile(path, &consecutiveErrors, maxReconnect)
			}

			consecutiveErrors = 0 // Reset on successful poll
		}
	}
}

func (t *tailer) processFile(path string, consecutiveErrors *int, maxReconnect time.Duration) {
	tracker := t.getOrCreateTracker(path)

	// Initialize tracker on first access
	if tracker.offset == 0 && tracker.lastMtime.IsZero() {
		sz, mt, err := t.statRemoteFile(path)
		if err != nil {
			t.logError(fmt.Errorf("stat %s: %w", path, err))
			return
		}
		tracker.lastMtime = mt
		tracker.lastSize = sz
		if strings.EqualFold(t.conf.StartPosition, "tail") {
			tracker.offset = sz
		}
		return
	}

	// Poll for changes
	size, mtime, err := t.statRemoteFile(path)
	if err != nil {
		t.logError(fmt.Errorf("stat %s: %w", path, err))
		*consecutiveErrors++
		if !t.conf.PoolEnabled {
			t.disconnect()
		}
		t.backoff(*consecutiveErrors, maxReconnect)
		return
	}

	// Detect file rotation or truncation
	if t.detectRotationOrTruncForTracker(tracker, size, mtime) {
		tracker.offset = 0
		tracker.lineBuffer.Reset()
		if err := t.persistTrackerOffset(tracker); err != nil {
			t.logError(fmt.Errorf("persist offset for %s after rotation: %w", path, err))
		}
	}

	// Update state
	tracker.lastMtime = mtime
	tracker.lastSize = size

	// Read new data if available
	if size > tracker.offset {
		if err := t.readDeltaForFile(path, tracker, size); err != nil {
			t.logError(fmt.Errorf("read %s: %w", path, err))
			*consecutiveErrors++
			if !t.conf.PoolEnabled {
				t.disconnect()
			}
			t.backoff(*consecutiveErrors, maxReconnect)
			return
		}

		if err := t.persistTrackerOffset(tracker); err != nil {
			t.logError(fmt.Errorf("persist offset for %s: %w", path, err))
		}
	}
}

func (t *tailer) detectRotationOrTruncForTracker(tracker *fileTracker, curSize int64, curMtime time.Time) bool {
	if curSize < tracker.offset {
		return true
	}
	if !tracker.lastMtime.IsZero() && curMtime.Before(tracker.lastMtime) {
		return true
	}
	if curSize == tracker.lastSize && curMtime.Before(tracker.lastMtime) {
		return true
	}
	return false
}

func (t *tailer) backoff(errorCount int, maxBackoff time.Duration) {
	// Exponential backoff: 2s, 4s, 8s, 16s, 32s, 60s (capped)
	backoff := t.reconnectBack * time.Duration(1<<uint(minInt(errorCount-1, 5)))
	if backoff > maxBackoff {
		backoff = maxBackoff
	}

	select {
	case <-t.ctx.Done():
		return
	case <-time.After(backoff):
	}
}

func (t *tailer) logError(err error) {
	select {
	case t.errCh <- err:
	default:
		// Error channel full, log to stderr
		fmt.Fprintf(os.Stderr, "[ssh_tailer] %v\n", err)
	}
}

func (t *tailer) disconnect() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnectLocked()
}

func (t *tailer) disconnectLocked() {
	if t.sftpClient != nil {
		_ = t.sftpClient.Close()
		t.sftpClient = nil
	}
	if t.sshClient != nil {
		_ = t.sshClient.Close()
		t.sshClient = nil
	}
}

// Legacy function for backward compatibility - restores state for single file mode
func (t *tailer) restoreOffset() error {
	// For backward compatibility with old single-file state_file config
	// New multi-file mode uses state_dir with per-file trackers
	if t.conf.StateDir == "" {
		return nil
	}

	// In multi-file mode, state is restored per-tracker in getOrCreateTracker
	// This function is kept for backward compatibility but does nothing
	return nil
}

// Legacy function for backward compatibility - persists state for single file mode
func (t *tailer) persistOffset() error {
	// For multi-file mode, use tracker-specific persistence
	path := t.conf.RemotePath
	if path == "" {
		return nil
	}
	tracker := t.getOrCreateTracker(path)
	return t.persistTrackerOffset(tracker)
}

// ---------------------- Utils ----------------------

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ---------------------- Fluent Bit Plugin Exports ----------------------

//export FLBPluginRegister
func FLBPluginRegister(def unsafe.Pointer) int {
	return input.FLBPluginRegister(def, "ssh_tailer", "Tail a remote log over SSH/SFTP with resume")
}

//export FLBPluginInit
func FLBPluginInit(ctx unsafe.Pointer) int {
	// Parse config properties
	get := func(key, dflt string) string {
		val := input.FLBPluginConfigKey(ctx, key)
		if val == "" {
			return dflt
		}
		return val
	}

	// Parse remote_paths (comma-separated)
	remotePaths := []string{}
	if pathsStr := get("remote_paths", ""); pathsStr != "" {
		for _, p := range strings.Split(pathsStr, ",") {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				remotePaths = append(remotePaths, trimmed)
			}
		}
	}

	conf := config{
		Address:         get("address", ""),
		SSHPort:         atoi(get("ssh_port", "22")),
		Username:        get("username", ""),
		Password:        get("password", ""),
		KeyFile:         get("key_file", ""),
		KnownHosts:      get("known_hosts", ""),
		RemotePath:      get("remote_path", ""),
		RemotePaths:     remotePaths,
		PollInterval:    time.Duration(float64Parse(get("poll_interval", "1.0")) * float64(time.Second)),
		ReadChunkBytes:  atoi(get("read_chunk", "65536")),
		Encoding:        get("encoding", "utf-8"),
		KeepaliveSecs:   atoi(get("keepalive_secs", "30")),
		StartPosition:   get("start_position", "tail"),
		StateDir:        get("state_dir", ""),
		Tag:             get("tag", ""),
		TagPrefix:       get("tag_prefix", ""),
		UseFilePath:     strings.ToLower(get("use_file_path", "false")) == "true",
		ConnectTimeout:  time.Duration(float64Parse(get("connect_timeout", "10.0")) * float64(time.Second)),
		MaxReconnectSec: atoi(get("max_reconnect_sec", "60")),
		UseInotify:      strings.ToLower(get("use_inotify", "false")) == "true",
		PoolEnabled:     strings.ToLower(get("pool_enabled", "false")) == "true",
		PoolMaxConns:    atoi(get("pool_max_conns", "5")),
		PoolIdleTimeout: time.Duration(float64Parse(get("pool_idle_timeout", "300.0")) * float64(time.Second)),
	}

	// Validate required config
	if conf.Address == "" || conf.Username == "" {
		fmt.Fprintf(os.Stderr, "[ssh_tailer] missing required config: address/username\n")
		return input.FLB_ERROR
	}

	// Must have either remote_path or remote_paths
	if conf.RemotePath == "" && len(conf.RemotePaths) == 0 {
		fmt.Fprintf(os.Stderr, "[ssh_tailer] missing required config: remote_path or remote_paths\n")
		return input.FLB_ERROR
	}

	// Validate chunk size
	if conf.ReadChunkBytes < 4096 {
		conf.ReadChunkBytes = 4096
	}
	if conf.ReadChunkBytes > 10*1024*1024 {
		conf.ReadChunkBytes = 10 * 1024 * 1024 // Cap at 10MB
	}

	// Validate pool settings
	if conf.PoolEnabled {
		if conf.PoolMaxConns < 1 {
			conf.PoolMaxConns = 5
		}
		if conf.PoolIdleTimeout < 30*time.Second {
			conf.PoolIdleTimeout = 30 * time.Second
		}
	}

	// Normalize state directory for multi-file support
	if conf.StateDir != "" {
		absPath, err := filepath.Abs(conf.StateDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[ssh_tailer] invalid state_dir path: %v\n", err)
			return input.FLB_ERROR
		}
		conf.StateDir = absPath

		if err := os.MkdirAll(conf.StateDir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "[ssh_tailer] state_dir mkdir: %v\n", err)
			return input.FLB_ERROR
		}
	}

	// Create context for lifecycle management
	pluginCtx, cancel := context.WithCancel(context.Background())

	// Initialize tailer with optimizations
	gm.Lock()
	g = &tailer{
		conf:      conf,
		files:     make(map[string]*fileTracker),
		outCh:     make(chan *logLine, 1000),
		errCh:     make(chan error, 100), // Larger buffer to avoid blocking
		stopCh:    make(chan struct{}),
		watcherCh: make(chan string, 100), // inotify notifications
		ctx:       pluginCtx,
		cancel:    cancel,
		linePool: &sync.Pool{
			New: func() interface{} {
				b := make([]byte, 0, 4096) // Pre-allocate 4KB
				return &b
			},
		},
	}
	gm.Unlock()

	// Start background goroutine
	go g.run()

	// Start error logger goroutine
	go func() {
		for {
			select {
			case <-pluginCtx.Done():
				return
			case err := <-g.errCh:
				fmt.Fprintf(os.Stderr, "[ssh_tailer] %v\n", err)
			}
		}
	}()

	return input.FLB_OK
}

//export FLBPluginInputCallback
func FLBPluginInputCallback(data *unsafe.Pointer, size *C.size_t) int {
	gm.RLock()
	tailer := g
	gm.RUnlock()

	if tailer == nil {
		return input.FLB_ERROR
	}

	// Check if we have any data available
	select {
	case logLine := <-tailer.outCh:
		// Build record map with metadata
		record := map[string]interface{}{
			"log":    decodeBytes(logLine.data, tailer.conf.Encoding),
			"host":   tailer.conf.Address,
			"file":   logLine.path,
			"offset": logLine.offset,
		}

		// Determine tag for this line
		tag := tailer.conf.Tag
		if tailer.conf.UseFilePath && tailer.conf.TagPrefix != "" {
			// Generate per-file tag: tag_prefix.filename or tag_prefix.path.to.file
			// Extract filename or use full path based on configuration
			filePath := logLine.path
			if strings.Contains(filePath, "/") {
				// Use full path with dots instead of slashes
				filePath = strings.ReplaceAll(filePath, "/", ".")
				// Remove leading dot if present
				filePath = strings.TrimPrefix(filePath, ".")
			}
			tag = tailer.conf.TagPrefix + "." + filePath
		}

		// Add tag to record if configured
		if tag != "" {
			record["tag"] = tag
		}

		// Return line to pool if available
		if tailer.linePool != nil {
			tailer.linePool.Put(&logLine.data)
		}

		// Create timestamp and record entry
		ts := input.FLBTime{Time: time.Now()}
		entry := []interface{}{ts, record}

		// Encode the entry
		enc := input.NewEncoder()
		packed, err := enc.Encode(entry)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[ssh_tailer] msgpack encode error: %v\n", err)
			return input.FLB_ERROR
		}

		// Return the encoded data
		*data = C.CBytes(packed)
		*size = C.size_t(len(packed))
		return input.FLB_OK

	default:
		// No data available, return OK and Fluent Bit will call us again
		return input.FLB_OK
	}
}

//export FLBPluginInputCleanupCallback
func FLBPluginInputCleanupCallback(p unsafe.Pointer) int {
	// nothing to cleanup per-callback
	return input.FLB_OK
}

//export FLBPluginExit
func FLBPluginExit() int {
	gm.Lock()
	tailer := g
	g = nil
	gm.Unlock()

	if tailer != nil {
		// Cancel context to stop all goroutines
		if tailer.cancel != nil {
			tailer.cancel()
		}

		// Close stop channel
		select {
		case <-tailer.stopCh:
			// Already closed
		default:
			close(tailer.stopCh)
		}

		// Give goroutines time to cleanup gracefully
		time.Sleep(100 * time.Millisecond)

		// Disconnect SSH/SFTP
		tailer.disconnect()

		// Persist final offset
		if err := tailer.persistOffset(); err != nil {
			fmt.Fprintf(os.Stderr, "[ssh_tailer] failed to persist final offset: %v\n", err)
		}
	}
	return input.FLB_OK
}

// ---------------------- Small helpers ----------------------

func atoi(s string) int {
	i, _ := strconv.Atoi(strings.TrimSpace(s))
	return i
}

func float64Parse(s string) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f
}

func decodeBytes(b []byte, enc string) string {
	// We assume UTF‑8 logs; for other encodings, you could add iconv support.
	return string(b)
}

func main() {
}
