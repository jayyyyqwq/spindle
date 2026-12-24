// Package broker manages named topics, each a spindle log, and the offsets
// consumer groups have committed.
//
// Group offsets live in a log of their own (the "_offsets" directory, a name no
// topic can have), one record per commit, fsynced before the commit returns.
// On start the log is replayed and the last record for each group and topic
// wins. That reuses the log's crash guarantees instead of inventing a second
// persistence format.
package broker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/jayyyyqwq/spindle"
)

var (
	// ErrInvalidName means a topic, group or similar name is not allowed.
	ErrInvalidName = errors.New("broker: invalid name")
	// ErrNoTopic means the topic does not exist.
	ErrNoTopic = errors.New("broker: no such topic")
	// ErrTooManyTopics means creating the topic would exceed Config.MaxTopics.
	ErrTooManyTopics = errors.New("broker: too many topics")
	// ErrBadOffset means a commit named an offset beyond the end of the topic.
	ErrBadOffset = errors.New("broker: offset is beyond the end of the topic")
)

// topicName allows only lower case, so that two names can never collide on a
// case-insensitive filesystem. It cannot start with "_" or ".", which keeps the
// reserved "_offsets" directory out of reach, and it cannot end with ".",
// because Windows treats "a." and "a" as the same directory, and two logs on
// one directory destroy each other's data.
var topicName = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]{0,98}[a-z0-9_-])?$`)

// windowsDevice names a directory cannot have on Windows, with or without an
// extension ("aux.txt" is as bad as "aux"). They are refused everywhere, so a
// topic created on one OS can be moved to another.
func windowsDevice(name string) bool {
	base, _, _ := strings.Cut(name, ".")
	switch base {
	case "con", "prn", "aux", "nul":
		return true
	}
	if len(base) == 4 && (strings.HasPrefix(base, "com") || strings.HasPrefix(base, "lpt")) {
		return base[3] >= '0' && base[3] <= '9'
	}
	return false
}

// Config configures a Broker. Only Dir is required.
type Config struct {
	Dir string
	FS  spindle.FS // the real disk by default

	// Log is the template for every topic's log. Dir is filled in per topic.
	Log spindle.Options

	MaxTopics int // 1000
}

// Broker owns the topics and the offsets log. It is safe for concurrent use.
type Broker struct {
	cfg     Config
	topics  map[string]*spindle.Log
	mu      sync.RWMutex
	offsets *spindle.Log

	omu     sync.Mutex // serialises offset commits with the map update
	offsetM map[offsetKey]uint64
}

type offsetKey struct{ group, topic string }

// Open opens every topic found on disk and replays the offsets log.
func Open(cfg Config) (*Broker, error) {
	if cfg.Dir == "" {
		return nil, errors.New("broker: Config.Dir is required")
	}
	if cfg.FS == nil {
		cfg.FS = spindle.OSFS()
	}
	if cfg.MaxTopics <= 0 {
		cfg.MaxTopics = 1000
	}
	b := &Broker{cfg: cfg, topics: map[string]*spindle.Log{}, offsetM: map[offsetKey]uint64{}}

	topicsDir := join(cfg.Dir, "topics")
	if err := cfg.FS.MkdirAll(topicsDir); err != nil {
		return nil, err
	}
	// Directories only: a stray file (desktop.ini, say) must not stop the server
	// from starting.
	names, err := cfg.FS.ListDirs(topicsDir)
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	for _, name := range names {
		if !ValidTopic(name) {
			continue // not ours
		}
		l, err := b.openTopic(name)
		if err != nil {
			b.closeAll()
			return nil, fmt.Errorf("broker: open topic %q: %w", name, err)
		}
		b.topics[name] = l
	}

	if err := b.openOffsets(); err != nil {
		b.closeAll()
		return nil, err
	}
	if err := b.clampOffsets(context.Background()); err != nil {
		b.closeAll()
		return nil, err
	}
	return b, nil
}

// clampOffsets pulls back any committed offset that is beyond the end of its
// topic. That happens after a crash when a topic runs with SyncInterval or
// SyncNever: the offsets log is always fsynced but the topic's last records may
// not have been, so a consumer's committed offset can point past what survived.
// Left alone, the consumer would later skip the new records that reuse those
// offsets without ever noticing.
func (b *Broker) clampOffsets(ctx context.Context) error {
	for key, off := range b.offsetM {
		l, ok := b.topics[key.topic]
		if !ok || off <= l.End() {
			continue
		}
		if _, err := b.offsets.Append(ctx, encodeOffset(key.group, key.topic, l.End())); err != nil {
			return fmt.Errorf("broker: clamp offset of %q on %q: %w", key.group, key.topic, err)
		}
		b.offsetM[key] = l.End()
	}
	return nil
}

func join(parts ...string) string { return strings.Join(parts, "/") }

func (b *Broker) openTopic(name string) (*spindle.Log, error) {
	opts := b.cfg.Log
	opts.Dir = join(b.cfg.Dir, "topics", name)
	opts.FS = b.cfg.FS
	return spindle.Open(opts)
}

func (b *Broker) openOffsets() error {
	opts := b.cfg.Log
	opts.Dir = join(b.cfg.Dir, "_offsets")
	opts.FS = b.cfg.FS
	opts.Sync = spindle.SyncAlways // a commit that returns must survive
	opts.RetentionBytes = 0        // deleting old records would delete live offsets
	l, err := spindle.Open(opts)
	if err != nil {
		return fmt.Errorf("broker: open offsets log: %w", err)
	}
	b.offsets = l

	for next := l.Start(); next < l.End(); {
		entries, err := l.Read(next, 1000, 1<<20)
		if err != nil {
			return fmt.Errorf("broker: replay offsets: %w", err)
		}
		if len(entries) == 0 {
			break
		}
		for _, e := range entries {
			group, topic, off, ok := decodeOffset(e)
			if ok {
				b.offsetM[offsetKey{group, topic}] = off
			}
			next = e.Offset + 1
		}
	}
	return nil
}

func encodeOffset(group, topic string, offset uint64) spindle.Record {
	v := binary.BigEndian.AppendUint64(nil, offset)
	return spindle.Record{Key: []byte(group + "\x00" + topic), Value: v}
}

func decodeOffset(e spindle.Entry) (group, topic string, offset uint64, ok bool) {
	g, t, found := strings.Cut(string(e.Key), "\x00")
	if !found || len(e.Value) != 8 {
		return "", "", 0, false
	}
	return g, t, binary.BigEndian.Uint64(e.Value), true
}

// ValidTopic reports whether name is an allowed topic name.
func ValidTopic(name string) bool { return topicName.MatchString(name) && !windowsDevice(name) }

// ValidGroup reports whether name is an allowed consumer group name.
func ValidGroup(name string) bool {
	return name != "" && len(name) <= 200 && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// Topic returns a topic's log. With create, a missing topic is created.
func (b *Broker) Topic(name string, create bool) (*spindle.Log, error) {
	if !ValidTopic(name) {
		return nil, fmt.Errorf("%w: topic %q must match %s", ErrInvalidName, name, topicName)
	}
	b.mu.RLock()
	l, ok := b.topics[name]
	b.mu.RUnlock()
	if ok {
		return l, nil
	}
	if !create {
		return nil, ErrNoTopic
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if l, ok := b.topics[name]; ok {
		return l, nil
	}
	if len(b.topics) >= b.cfg.MaxTopics {
		return nil, ErrTooManyTopics
	}
	l, err := b.openTopic(name)
	if err != nil {
		return nil, err
	}
	b.topics[name] = l
	return l, nil
}

// Topics lists topic names in order.
func (b *Broker) Topics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(b.topics))
	for n := range b.topics {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// CommitOffset records that group has consumed topic up to offset: the next
// record it wants is offset. It returns after the commit is durable.
func (b *Broker) CommitOffset(ctx context.Context, group, topic string, offset uint64) error {
	if !ValidGroup(group) {
		return fmt.Errorf("%w: group", ErrInvalidName)
	}
	l, err := b.Topic(topic, false)
	if err != nil {
		return err
	}
	if offset > l.End() {
		return fmt.Errorf("%w: %d > %d", ErrBadOffset, offset, l.End())
	}

	b.omu.Lock()
	defer b.omu.Unlock()
	if _, err := b.offsets.Append(ctx, encodeOffset(group, topic, offset)); err != nil {
		return err
	}
	b.offsetM[offsetKey{group, topic}] = offset
	return nil
}

// Offset returns the committed offset of group for topic.
func (b *Broker) Offset(group, topic string) (uint64, bool) {
	b.omu.Lock()
	defer b.omu.Unlock()
	off, ok := b.offsetM[offsetKey{group, topic}]
	return off, ok
}

// Close closes every log.
func (b *Broker) Close() error { return b.closeAll() }

func (b *Broker) closeAll() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var errs []error
	for _, l := range b.topics {
		errs = append(errs, l.Close())
	}
	if b.offsets != nil {
		errs = append(errs, b.offsets.Close())
	}
	return errors.Join(errs...)
}
