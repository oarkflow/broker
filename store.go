package broker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Store interface {
	DeclareQueue(context.Context, QueueConfig) error
	DeclareTopic(context.Context, TopicConfig) error
	DeclareStream(context.Context, StreamConfig) error
	Append(context.Context, Message, []Destination) ([]Message, error)
	Lease(context.Context, LeaseRequest) ([]Message, error)
	Ack(context.Context, AckRequest) error
	Nack(context.Context, NackRequest) error
	ExtendLease(context.Context, LeaseRequest) error
	Update(context.Context, Message) error
	Get(context.Context, string) (Message, bool, error)
	History(context.Context, string) ([]MessageHistory, error)
	ListQueue(context.Context, string, int) ([]Message, error)
	ListDLQ(context.Context, string, int) ([]Message, error)
	ListTopic(context.Context, string, int) ([]Message, error)
	ReadTopic(context.Context, string, string, int) ([]Message, error)
	Move(context.Context, MoveRequest) (MoveResult, error)
	PauseQueue(context.Context, string) error
	ResumeQueue(context.Context, string) error
	PurgeQueue(context.Context, string) (int, error)
	ReadStream(context.Context, StreamReadRequest) ([]Message, error)
	CommitOffset(context.Context, OffsetCommit) error
	ConsumerOffset(context.Context, OffsetCommit) (uint64, error)
	Stats(context.Context) (StoreStats, error)
	SweepLeases(context.Context, time.Time) (int, error)
	Close() error
}

// QueueConfigLookup exposes the effective queue declaration for partitioned
// queue state machines that need to apply the same configuration on each Raft
// replica before processing queue operations.
type QueueConfigLookup interface {
	LookupQueueConfig(context.Context, string) (QueueConfig, bool, error)
}

type AppendEntry struct {
	Message      Message       `json:"message"`
	Destinations []Destination `json:"destinations"`
}

type AtomicStore interface {
	AppendAtomic(context.Context, []AppendEntry) ([]Message, error)
}

type MinimalAtomicStore interface {
	AppendAtomicMinimal(context.Context, []AppendEntry) error
}

// OffsetAppendStore atomically commits a stream consumer offset with a batch of
// produced messages. Implementations must persist both effects as one unit.
type OffsetAppendStore interface {
	CommitOffsetAndAppend(context.Context, OffsetCommit, []AppendEntry) ([]Message, error)
}

// QueueReadyCounter reports messages that have not yet been leased from one
// queue, without materializing the queue contents.
type QueueReadyCounter interface {
	QueueReadyCount(context.Context, string) (int, error)
}

// ConsumerOffsetLister is an optional extension for stores that can enumerate
// durable consumer-group offsets for a stream. It keeps custom Store
// implementations source-compatible while allowing built-in stores to provide
// authoritative offset listings.
type ConsumerOffsetLister interface {
	ConsumerOffsets(context.Context, string, string) (map[string]uint64, error)
}

// OwnedAtomicStore is the zero-copy batch append path. Ownership of message
// payload/header/metadata slices and maps transfers to the store; callers must
// not mutate entries after the method returns.
type OwnedAtomicStore interface {
	AppendAtomicOwned(context.Context, []AppendEntry) error
}

type BatchAckStore interface {
	AckBatch(context.Context, []AckRequest) []error
}

type BatchUpdateStore interface {
	UpdateBatch(context.Context, []Message) []error
}

type LeaseRequest struct {
	Queue             string
	Partition         int
	Partitioned       bool
	ConsumerID        string
	ConsumerGroup     string
	Limit             int
	VisibilityTimeout time.Duration
	LeaseToken        string
	MessageID         string
	TenantID          string `json:"tenant_id,omitempty"`
	// Accept is evaluated before a message is leased. It is process-local and
	// intentionally excluded from wire/WAL encoding; embedded dispatch uses it
	// to ensure a consumer never leases work assigned to another consumer.
	Accept func(Message) bool `json:"-"`
}

type AckRequest struct {
	MessageID   string `json:"message_id,omitempty"`
	Queue       string `json:"queue,omitempty"`
	Partition   int    `json:"partition,omitempty"`
	Partitioned bool   `json:"partitioned,omitempty"`
	LeaseToken  string `json:"lease_token,omitempty"`
	ConsumerID  string `json:"consumer_id,omitempty"`
}

type NackAction string

const (
	NackRequeue NackAction = "requeue"
	NackRetry   NackAction = "retry"
	NackDLQ     NackAction = "dlq"
	NackReject  NackAction = "reject"
)

type NackRequest struct {
	MessageID        string        `json:"message_id,omitempty"`
	Queue            string        `json:"queue,omitempty"`
	Partition        int           `json:"partition,omitempty"`
	Partitioned      bool          `json:"partitioned,omitempty"`
	LeaseToken       string        `json:"lease_token,omitempty"`
	ConsumerID       string        `json:"consumer_id,omitempty"`
	Action           NackAction    `json:"action,omitempty"`
	Reason           string        `json:"reason,omitempty"`
	Error            string        `json:"error,omitempty"`
	Delay            time.Duration `json:"delay,omitempty"`
	DLQ              string        `json:"dlq,omitempty"`
	ResetLease       bool          `json:"reset_lease,omitempty"`
	IncrementAttempt bool          `json:"increment_attempt,omitempty"`
}

type MoveMode string

const (
	MoveRemoveSource MoveMode = "move"
	MoveCopy         MoveMode = "copy"
	MoveReplay       MoveMode = "replay"
	MoveReroute      MoveMode = "reroute"
	MoveQuarantine   MoveMode = "quarantine"
	MovePark         MoveMode = "park"
	MoveArchive      MoveMode = "archive"
)

type StreamReadRequest struct {
	Stream        string `json:"stream"`
	ConsumerGroup string `json:"consumer_group,omitempty"`
	AfterOffset   uint64 `json:"after_offset,omitempty"`
	Limit         int    `json:"limit,omitempty"`
	TenantID      string `json:"tenant_id,omitempty"`
}

type OffsetCommit struct {
	Stream        string `json:"stream"`
	ConsumerGroup string `json:"consumer_group"`
	Offset        uint64 `json:"offset"`
	TenantID      string `json:"tenant_id,omitempty"`
	// Partitioned scopes the checkpoint to Partition of an assigned stream.
	// It distinguishes partition zero from the legacy stream-wide offset.
	Partitioned bool `json:"partitioned,omitempty"`
	Partition   int  `json:"partition,omitempty"`
	// TransactionID makes CommitOffsetAndAppend retries idempotent when set.
	TransactionID string `json:"transaction_id,omitempty"`
}

// OffsetAppendTransaction retains compact output metadata for retry-safe
// offset-plus-append operations. Entries are scoped by tenant and bounded by
// the store; full messages are resolved from the message index when available.
type OffsetAppendTransaction struct {
	Fingerprint string                        `json:"fingerprint"`
	Messages    []Message                     `json:"messages,omitempty"`
	Outputs     []OffsetAppendOutputReference `json:"outputs,omitempty"`
	CreatedAt   time.Time                     `json:"created_at"`
}

// OffsetAppendOutputReference preserves the assigned destination for one
// transaction result so recovery can refresh stream offsets after commit.
type OffsetAppendOutputReference struct {
	Kind      DestinationKind `json:"kind"`
	Name      string          `json:"name"`
	Partition int             `json:"partition"`
	MessageID string          `json:"message_id"`
}

type MoveRequest struct {
	SourceType      DestinationKind `json:"source_type"`
	Source          string          `json:"source"`
	DestinationType DestinationKind `json:"destination_type"`
	Destination     string          `json:"destination"`
	MessageIDs      []string        `json:"message_ids,omitempty"`
	Filter          MessageFilter   `json:"filter,omitempty"`
	Mode            MoveMode        `json:"mode"`
	PreserveID      bool            `json:"preserve_id"`
	PreserveOffset  bool            `json:"preserve_offset"`
	ResetAttempts   bool            `json:"reset_attempts"`
	ResetLease      bool            `json:"reset_lease"`
	ResetError      bool            `json:"reset_error"`
	Reason          string          `json:"reason,omitempty"`
	Actor           string          `json:"actor,omitempty"`
	DryRun          bool            `json:"dry_run"`
}

type MessageFilter struct {
	Status   MessageStatus     `json:"status,omitempty"`
	Type     string            `json:"type,omitempty"`
	TenantID string            `json:"tenant_id,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
}

type MoveResult struct {
	Moved                 int      `json:"moved"`
	Copied                int      `json:"copied"`
	Skipped               int      `json:"skipped"`
	MessageIDs            []string `json:"message_ids,omitempty"`
	DestinationMessageIDs []string `json:"destination_message_ids,omitempty"`
	Destination           string   `json:"destination"`
	DryRun                bool     `json:"dry_run"`
}

type StoreStats struct {
	Queues         map[string]int               `json:"queues"`
	Topics         map[string]int               `json:"topics"`
	Streams        map[string]int               `json:"streams"`
	Offsets        map[string]map[string]uint64 `json:"offsets,omitempty"`
	DLQ            map[string]int               `json:"dlq"`
	Messages       int                          `json:"messages"`
	Leased         int                          `json:"leased"`
	DeadLetter     int                          `json:"dead_letter"`
	WALGroupCommit WALGroupCommitStats          `json:"wal_group_commit,omitempty"`
}

// WALGroupCommitStats reports cumulative work performed by a WAL group-commit
// writer. CoalesceWaitNanos is the total time requests spent being collected
// into batches, excluding WAL writes and fsyncs.
type WALGroupCommitStats struct {
	Batches                  uint64 `json:"batches"`
	Requests                 uint64 `json:"requests"`
	MaxBatchSize             uint64 `json:"max_batch_size"`
	CoalesceWaitNanos        uint64 `json:"coalesce_wait_nanos"`
	CurrentCoalesceWaitNanos uint64 `json:"current_coalesce_wait_nanos"`
	Errors                   uint64 `json:"errors"`
}

type memoryQueue struct {
	cfg         QueueConfig
	ids         []string
	head        int
	depth       int
	hasPriority bool
	state       QueueState
	// ready wakes a consumer waiting for work. It is a coalescing one-slot
	// signal, not a queue: a publisher that notifies while a consumer is already
	// awake loses nothing, because the consumer re-reads the store either way.
	//
	// Without it a waiting consumer learns about a newly available message only
	// on its next poll tick, which puts a hard floor on pickup latency equal to
	// the poll interval: 25ms over HTTP long-poll and 5ms for an embedded
	// subscription. Publishing costs one non-blocking send.
	ready chan struct{}
}

// notifyReady wakes one waiter without blocking. The channel has capacity one, so
// repeated notifications coalesce and a publisher is never slowed by a slow or
// absent consumer.
func (q *memoryQueue) notifyReady() {
	if q == nil || q.ready == nil {
		return
	}
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// notifyQueueReadyLocked wakes a consumer waiting on the named queue. A nack or
// an expiry sweep can make a message leasable again, and a move can deliver one
// into a queue that had none. Callers must hold s.mu.
func (s *MemoryStore) notifyQueueReadyLocked(name string) {
	if name == "" {
		return
	}
	if q, ok := s.queues[name]; ok {
		q.notifyReady()
	}
}

type memoryTopic struct {
	cfg   TopicConfig
	ids   []string
	state QueueState
}

type memoryStream struct {
	cfg    StreamConfig
	ids    []string
	offset uint64
	// readHint is a lower bound on the index of the first entry whose offset
	// exceeds the last requested after-offset. Stream offsets are assigned
	// monotonically as ids are appended, so a consumer reading sequentially can
	// start near the tail instead of scanning the whole stream from index 0.
	//
	// It is only ever a hint, and is corrected by walking backwards on each read,
	// so removals and out-of-order reads cannot make it return the wrong message.
	//
	// Atomic because ReadStream runs under the store read lock, so several readers
	// can be updating it concurrently. A stale or lost update only costs a longer
	// backward walk.
	readHint atomic.Int64
}

type MemoryStore struct {
	mu                 sync.RWMutex
	queues             map[string]*memoryQueue
	queueReservations  map[string]map[string]int
	reservedQueueDepth map[string]int
	topics             map[string]*memoryTopic
	streams            map[string]*memoryStream
	messages           map[string]*Message
	history            map[string][]MessageHistory
	offsets            map[string]map[string]uint64
	offsetTx           map[string]OffsetAppendTransaction
	dedup              map[string]time.Time
	idemp              map[string]string
	producerSeq        map[string]ProducerState
	moveOps            map[string]MoveResult
	// moveOrder and moveOrderAt track move-result insertion so Cleanup can evict
	// the oldest. moveOps alone cannot be pruned: its keys are caller-supplied
	// operation ids, so nothing else in the store refers to them.
	moveOrder       []string
	moveOrderAt     []time.Time
	moveSeen        map[string]struct{}
	rand            *mathrand.Rand
	historyLimit    int
	retainCompleted bool
	completed       map[string]struct{}
	completedOrder  []string
	completedNext   int
	completedLimit  int
	closed          bool
	// pending holds ids applied to memory whose WAL record is not yet fsynced.
	// They are hidden from Get/ReadStream until committed; if the fsync fails the
	// store is faulted and they stay hidden forever, so a failed append is never
	// observable.
	pending map[string]struct{}

	// leased indexes messages with an active lease so lease sweeps cost
	// O(leased) instead of O(all retained messages). Entries may be stale (the
	// message was acked or moved); sweeps prune them. leasedMu is always taken
	// after mu. Every fullSweepEvery-th sweep still scans all messages to catch
	// any status transition that bypassed noteLeasedLocked.
	leasedMu   sync.Mutex
	leased     map[string]struct{}
	sweepCount int

	// Compact backlog (see store_cold.go).
	compact     bool
	cold        map[string]coldSlot
	coldScratch []byte
	tenants     map[string]string
}

const fullSweepEvery = 30

// noteLeasedLocked records m in the lease index when it is leased. Callers hold
// s.mu for writing.
func (s *MemoryStore) noteLeasedLocked(m *Message) {
	if m == nil || !isInFlightLeaseStatus(m.Status) {
		return
	}
	s.leasedMu.Lock()
	if s.leased == nil {
		s.leased = make(map[string]struct{})
	}
	s.leased[m.ID] = struct{}{}
	s.leasedMu.Unlock()
}

// leasedCandidatesLocked returns the messages to inspect for lease expiry and
// prunes index entries that are no longer leased. Callers hold s.mu (read or
// write); it takes leasedMu itself. full forces a scan of every message and
// rebuilds the index.
func (s *MemoryStore) leasedCandidatesLocked(full bool) []*Message {
	s.leasedMu.Lock()
	defer s.leasedMu.Unlock()
	if full {
		s.leased = make(map[string]struct{})
		out := make([]*Message, 0)
		for id, m := range s.messages {
			if isInFlightLeaseStatus(m.Status) {
				s.leased[id] = struct{}{}
				out = append(out, m)
			}
		}
		return out
	}
	out := make([]*Message, 0, len(s.leased))
	for id := range s.leased {
		m := s.messages[id]
		if m == nil || !isInFlightLeaseStatus(m.Status) {
			delete(s.leased, id)
			continue
		}
		out = append(out, m)
	}
	return out
}

// isInFlightLeaseStatus includes the states a consumer enters after it takes a
// lease. The lease remains authoritative until Ack/Nack even while the message
// is marked processing or progressing, so all of these states must expire and
// be redelivered when the consumer disappears.
func isInFlightLeaseStatus(status MessageStatus) bool {
	switch status {
	case MessageLeased, MessageDelivered, MessageProcessing, MessageProgressing:
		return true
	default:
		return false
	}
}

func (s *MemoryStore) dropLeased(id string) {
	s.leasedMu.Lock()
	delete(s.leased, id)
	s.leasedMu.Unlock()
}

// leasedCount reports how many messages the lease index currently holds. It
// takes only leasedMu, never the store lock, so callers can cheaply decide
// whether a sweep has any work to do.
func (s *MemoryStore) leasedCount() int {
	s.leasedMu.Lock()
	defer s.leasedMu.Unlock()
	return len(s.leased)
}

func (s *MemoryStore) nextSweepFull() bool {
	s.leasedMu.Lock()
	defer s.leasedMu.Unlock()
	s.sweepCount++
	return s.sweepCount%fullSweepEvery == 0
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{queues: map[string]*memoryQueue{}, queueReservations: map[string]map[string]int{}, reservedQueueDepth: map[string]int{}, topics: map[string]*memoryTopic{}, streams: map[string]*memoryStream{}, messages: map[string]*Message{}, history: map[string][]MessageHistory{}, offsets: map[string]map[string]uint64{}, offsetTx: map[string]OffsetAppendTransaction{}, dedup: map[string]time.Time{}, idemp: map[string]string{}, producerSeq: map[string]ProducerState{}, moveOps: map[string]MoveResult{}, moveSeen: map[string]struct{}{}, rand: mathrand.New(mathrand.NewSource(time.Now().UnixNano())), historyLimit: 32, retainCompleted: true, completed: map[string]struct{}{}, completedLimit: 65536, compact: compactBacklogDefault}
}

func (*MemoryStore) ConfirmationLevel() ConfirmLevel { return ConfirmEnqueued }

func (s *MemoryStore) addCompletedTombstoneLocked(id string) {
	if id == "" || s.completedLimit <= 0 {
		return
	}
	if _, exists := s.completed[id]; exists {
		return
	}
	if len(s.completedOrder) < s.completedLimit {
		s.completedOrder = append(s.completedOrder, id)
	} else {
		old := s.completedOrder[s.completedNext]
		delete(s.completed, old)
		s.completedOrder[s.completedNext] = id
		s.completedNext++
		if s.completedNext == len(s.completedOrder) {
			s.completedNext = 0
		}
	}
	s.completed[id] = struct{}{}
}

func (s *MemoryStore) wasCompleted(id string) bool {
	s.mu.RLock()
	_, ok := s.completed[id]
	s.mu.RUnlock()
	return ok
}

func (s *MemoryStore) SetRetainCompleted(retain bool) {
	s.mu.Lock()
	s.retainCompleted = retain
	if !retain {
		for id, m := range s.messages {
			if m != nil && (m.Status == MessageCompleted || m.Status == MessagePurged) {
				if m.Status == MessageCompleted {
					s.addCompletedTombstoneLocked(id)
				}
				delete(s.messages, id)
				delete(s.history, id)
			}
		}
		for _, q := range s.queues {
			s.advanceQueueHeadLocked(q)
		}
	}
	s.mu.Unlock()
}

func (s *MemoryStore) SetHistoryLimit(limit int) {
	if limit < 0 {
		limit = 0
	}
	s.mu.Lock()
	s.historyLimit = limit
	if limit == 0 {
		s.history = map[string][]MessageHistory{}
	}
	s.mu.Unlock()
}

func (s *MemoryStore) DeclareQueue(ctx context.Context, cfg QueueConfig) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot alter shared queue configuration")
	}
	if cfg.Name == "" {
		return errf(ErrInvalidMessage, "queue name required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if q, ok := s.queues[cfg.Name]; ok {
		updated := mergeQueueConfig(q.cfg, cfg)
		if reserved := s.reservedQueueDepth[cfg.Name]; reserved > 0 && updated.MaxDepth > 0 && q.depth+reserved > updated.MaxDepth {
			return ErrBackpressure
		}
		q.cfg = updated
		if q.state == "" {
			q.state = QueueActive
		}
		return nil
	}
	if cfg.VisibilityTimeout <= 0 {
		cfg.VisibilityTimeout = 30 * time.Second
	}
	if cfg.RetryPolicy.MaxAttempts <= 0 {
		cfg.RetryPolicy = DefaultRetryPolicy()
	}
	s.queues[cfg.Name] = &memoryQueue{cfg: cfg, state: QueueActive, ready: make(chan struct{}, 1)}
	return nil
}

func (s *MemoryStore) LookupQueueConfig(ctx context.Context, name string) (QueueConfig, bool, error) {
	if err := ctx.Err(); err != nil {
		return QueueConfig{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	queue, ok := s.queues[name]
	if !ok {
		return QueueConfig{}, false, nil
	}
	return queue.cfg, true, nil
}

func (s *MemoryStore) DeclareTopic(ctx context.Context, cfg TopicConfig) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot alter shared topic configuration")
	}
	if cfg.Name == "" {
		return errf(ErrInvalidMessage, "topic name required")
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.topics[cfg.Name]; ok {
		t.cfg = cfg
		if cfg.Paused {
			t.state = QueuePaused
		} else {
			t.state = QueueActive
		}
		return nil
	}
	state := QueueActive
	if cfg.Paused {
		state = QueuePaused
	}
	s.topics[cfg.Name] = &memoryTopic{cfg: cfg, state: state}
	return nil
}

func (s *MemoryStore) DeclareStream(ctx context.Context, cfg StreamConfig) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot alter shared stream configuration")
	}
	if cfg.Name == "" {
		return errf(ErrInvalidMessage, "stream name required")
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.streams[cfg.Name]; ok {
		st.cfg = cfg
		return nil
	}
	s.streams[cfg.Name] = &memoryStream{cfg: cfg}
	return nil
}

func mergeQueueConfig(old, new QueueConfig) QueueConfig {
	if new.Name != "" {
		old.Name = new.Name
	}
	if new.Durable {
		old.Durable = true
	}
	if new.Workers > 0 {
		old.Workers = new.Workers
	}
	if new.MaxInFlight > 0 {
		old.MaxInFlight = new.MaxInFlight
	}
	if new.MaxDepth > 0 {
		old.MaxDepth = new.MaxDepth
	}
	if new.VisibilityTimeout > 0 {
		old.VisibilityTimeout = new.VisibilityTimeout
	}
	if new.AckMode != "" {
		old.AckMode = new.AckMode
	}
	if new.RetryPolicy.MaxAttempts > 0 {
		old.RetryPolicy = new.RetryPolicy
	}
	if new.DLQ != "" {
		old.DLQ = new.DLQ
	}
	if new.Ordering != "" {
		old.Ordering = new.Ordering
	}
	if new.Backpressure != "" {
		old.Backpressure = new.Backpressure
	}
	return old
}

// Append stores a message and returns one entry per destination.
//
// The returned Messages share their Payload, Headers and Metadata with the
// stored message; only the struct fields differ. Treat those three as read-only.
// Use Get for a deep copy when the caller intends to modify them.
func (s *MemoryStore) Append(ctx context.Context, msg Message, dests []Destination) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	tenant, err := resolveTenant(ctx, msg.TenantID)
	if err != nil {
		return nil, err
	}
	msg.TenantID = tenant
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLockedCollect(msg, dests, true, false, false)
}

func (s *MemoryStore) appendLocked(msg Message, dests []Destination) ([]Message, error) {
	return s.appendLockedCollect(msg, dests, true, false, false)
}

func (s *MemoryStore) appendLockedCollect(msg Message, dests []Destination, collect, owned, replay bool) ([]Message, error) {
	if s.closed {
		return nil, ErrClosed
	}
	if msg.ID == "" {
		return nil, errf(ErrInvalidMessage, "message id required")
	}
	// Partitioned is delivery metadata returned by queue partition polling; it
	// must never be accepted as persisted publisher input.
	msg.Partitioned = false
	if replay {
		if existing := s.peekMsg(msg.ID); existing != nil {
			if collect {
				return []Message{cloneMessage(*existing)}, nil
			}
			return nil, nil
		}
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
	if msg.AvailableAt.IsZero() {
		msg.AvailableAt = msg.CreatedAt
	}
	if msg.Status == "" {
		msg.Status = MessageAccepted
	}
	if !replay && msg.DeduplicationID != "" {
		key := tenantScopedKey(msg.TenantID, msg.DeduplicationID)
		if until, ok := s.dedup[key]; ok && until.After(time.Now()) {
			return nil, ErrDuplicateMessage
		}
	}
	if !replay && msg.IdempotencyKey != "" {
		key := tenantScopedKey(msg.TenantID, msg.IdempotencyKey)
		if existing, ok := s.idemp[key]; ok && existing != "" {
			return nil, ErrDuplicateMessage
		}
	}
	if !replay && msg.ProducerID != "" && msg.ProducerSequence != nil {
		if err := validateProducerSequence(s.producerSeq[producerStateKey(msg.TenantID, msg.ProducerID)], msg); err != nil {
			return nil, err
		}
	}
	if len(dests) == 0 {
		dests = []Destination{{Kind: DestinationTopic, Name: msg.Topic}}
	}
	if err := s.validateDestinationsLocked(msg, dests); err != nil {
		return nil, err
	}
	if err := s.validateAppendMessageIDsLocked(msg, dests, nil); err != nil {
		return nil, err
	}
	var out []Message
	if collect {
		out = make([]Message, 0, len(dests))
	}
	copyNo := 0
	now := time.Now()
	for _, d := range dests {
		if d.Name == "" {
			continue
		}
		var m Message
		if owned && copyNo == 0 {
			m = msg
		} else {
			m = cloneMessage(msg)
		}
		if copyNo > 0 {
			m.ParentID = msg.ID
			m.ID = msg.ID + ":copy:" + itoa(copyNo)
		}
		copyNo++
		switch d.Kind {
		case DestinationTopic:
			if _, ok := s.topics[d.Name]; !ok {
				s.topics[d.Name] = &memoryTopic{cfg: TopicConfig{Name: d.Name, Partitions: 1}, state: QueueActive}
			}
			m.Topic = d.Name
			m.Status = MessagePersisted
			s.messages[m.ID] = &m
			s.noteLeasedLocked(s.messages[m.ID])
			s.topics[d.Name].ids = append(s.topics[d.Name].ids, m.ID)
			s.addHistoryLocked(m.ID, MessagePersisted, "topic_append", "", d.Name, "", "", "")
		case DestinationQueue, DestinationDLQ:
			if _, ok := s.queues[d.Name]; !ok {
				s.queues[d.Name] = &memoryQueue{cfg: QueueConfig{Name: d.Name, VisibilityTimeout: 30 * time.Second, RetryPolicy: DefaultRetryPolicy()}, state: QueueActive, ready: make(chan struct{}, 1)}
			}
			q := s.queues[d.Name]
			q.notifyReady()
			if q.cfg.MaxDepth > 0 && q.depth+s.reservedQueueDepth[d.Name] >= q.cfg.MaxDepth {
				if handled, err := s.applyBackpressureLocked(q, d.Name, &m); handled || err != nil {
					if err != nil {
						return out, err
					}
					if collect {
						out = append(out, sharedMessage(m))
					}
					continue
				}
			}
			m.Queue = d.Name
			if d.Kind == DestinationDLQ {
				m.Status = MessageDeadLettered
			} else if m.AvailableAt.After(now) {
				m.Status = MessageScheduled
			} else {
				m.Status = MessageQueued
			}
			m.LeaseToken = ""
			m.LeaseUntil = time.Time{}
			if s.compactableLocked(&m) {
				s.demoteLocked(&m, q)
			} else {
				s.messages[m.ID] = &m
				s.noteLeasedLocked(s.messages[m.ID])
			}
			q.ids = append(q.ids, m.ID)
			q.depth++
			if m.Priority != 0 {
				q.hasPriority = true
			}
			s.addHistoryLocked(m.ID, m.Status, "queue_append", "", d.Name, "", "", "")
		case DestinationStream, DestinationArchive:
			if _, ok := s.streams[d.Name]; !ok {
				s.streams[d.Name] = &memoryStream{cfg: StreamConfig{Name: d.Name, Partitions: 1}}
			}
			st := s.streams[d.Name]
			st.offset++
			m.Stream = d.Name
			m.Offset = st.offset
			m.Status = MessagePersisted
			s.messages[m.ID] = &m
			s.noteLeasedLocked(s.messages[m.ID])
			st.ids = append(st.ids, m.ID)
			s.addHistoryLocked(m.ID, MessagePersisted, "stream_append", "", d.Name, "", "", "")
		}
		if collect {
			out = append(out, sharedMessage(m))
		}
	}
	if msg.DeduplicationID != "" {
		s.dedup[tenantScopedKey(msg.TenantID, msg.DeduplicationID)] = time.Now().Add(dedupWindow(msg))
	}
	if msg.IdempotencyKey != "" {
		s.idemp[tenantScopedKey(msg.TenantID, msg.IdempotencyKey)] = msg.ID
	}
	if msg.ProducerID != "" && msg.ProducerSequence != nil {
		key := producerStateKey(msg.TenantID, msg.ProducerID)
		s.producerSeq[key] = advanceProducerState(s.producerSeq[key], msg)
	}
	return out, nil
}

func (s *MemoryStore) AppendAtomic(ctx context.Context, entries []AppendEntry) ([]Message, error) {
	return s.appendAtomic(ctx, entries, true, false)
}

func (s *MemoryStore) AppendAtomicMinimal(ctx context.Context, entries []AppendEntry) error {
	_, err := s.appendAtomic(ctx, entries, false, false)
	return err
}

func (s *MemoryStore) AppendAtomicOwned(ctx context.Context, entries []AppendEntry) error {
	_, err := s.appendAtomic(ctx, entries, false, true)
	return err
}

// storedAppendEntries captures the exact IDs, timestamps, offsets and copy
// metadata assigned by the in-memory index before the durable acknowledgement.
// Replaying caller inputs would lose those generated values.
func storedAppendEntries(messages []Message) []AppendEntry {
	entries := make([]AppendEntry, 0, len(messages))
	// One backing array for every single-element destination list.
	destinations := make([]Destination, 0, len(messages))
	for _, message := range messages {
		// Drop-newest is intentionally not durable state: the incoming record was
		// rejected by the queue's capacity policy and is never deliverable.
		if message.Status == MessagePurged && message.Queue != "" {
			continue
		}
		var destination Destination
		switch {
		case message.Queue != "":
			destination = Destination{Kind: DestinationQueue, Name: message.Queue}
			if message.Status == MessageDeadLettered {
				destination.Kind = DestinationDLQ
			}
		case message.Stream != "":
			destination = Destination{Kind: DestinationStream, Name: message.Stream}
		case message.Topic != "":
			destination = Destination{Kind: DestinationTopic, Name: message.Topic}
		default:
			continue
		}
		destinations = append(destinations, destination)
		entries = append(entries, AppendEntry{Message: message, Destinations: destinations[len(destinations)-1 : len(destinations) : len(destinations)]})
	}
	return entries
}

// prepareAppendAtomic validates an append and assigns its exact stored IDs,
// timestamps, destinations and stream offsets without changing visible state.
// Durable stores persist this prepared form before installing it in memory, so
// a failed fsync cannot expose an unacknowledged record.
func (s *MemoryStore) prepareAppendAtomic(ctx context.Context, entries []AppendEntry) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	entries = append([]AppendEntry(nil), entries...)
	for i := range entries {
		tenant, err := resolveTenant(ctx, entries[i].Message.TenantID)
		if err != nil {
			return nil, err
		}
		entries[i].Message.TenantID = tenant
		entries[i].Message.Partitioned = false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.validateAtomicLocked(entries); err != nil {
		return nil, err
	}
	now := time.Now()
	streamOffsets := make(map[string]uint64)
	queueDepths := make(map[string]int)
	out := make([]Message, 0, len(entries))
	for _, entry := range entries {
		msg := cloneMessage(entry.Message)
		if msg.CreatedAt.IsZero() {
			msg.CreatedAt = now
		}
		if msg.AvailableAt.IsZero() {
			msg.AvailableAt = msg.CreatedAt
		}
		if msg.Status == "" {
			msg.Status = MessageAccepted
		}
		dests := entry.Destinations
		if len(dests) == 0 {
			dests = []Destination{{Kind: DestinationTopic, Name: msg.Topic}}
		}
		copyNo := 0
		for _, dest := range dests {
			if dest.Name == "" {
				continue
			}
			// msg is already a private clone; only fan-out copies need another.
			m := msg
			if copyNo > 0 {
				m = cloneMessage(msg)
				m.ParentID = msg.ID
				m.ID = msg.ID + ":copy:" + itoa(copyNo)
			}
			copyNo++
			switch dest.Kind {
			case DestinationTopic:
				m.Topic = dest.Name
				m.Status = MessagePersisted
			case DestinationQueue, DestinationDLQ:
				m.Queue = dest.Name
				m.LeaseToken = ""
				m.LeaseUntil = time.Time{}
				if dest.Kind == DestinationDLQ {
					m.Status = MessageDeadLettered
				} else if m.AvailableAt.After(now) {
					m.Status = MessageScheduled
				} else {
					m.Status = MessageQueued
				}
				q := s.queues[dest.Name]
				depth, seen := queueDepths[dest.Name]
				if !seen && q != nil {
					depth = q.depth + s.reservedQueueDepth[dest.Name]
				}
				if q != nil && q.cfg.MaxDepth > 0 && depth >= q.cfg.MaxDepth {
					switch q.cfg.Backpressure {
					case BackpressureDropNewest:
						m.Status = MessagePurged
					case BackpressureDLQ:
						m.OriginalQueue = firstNonEmpty(m.OriginalQueue, dest.Name)
						m.Queue = firstNonEmpty(q.cfg.DLQ, dest.Name+".dlq")
						m.Status = MessageDeadLettered
						m.DeadLetterReason = "backpressure"
					default:
						// Drop-oldest keeps the queue at the configured depth;
						// rejecting/blocking policies were rejected by validation.
					}
				} else {
					queueDepths[dest.Name] = depth + 1
				}
			case DestinationStream, DestinationArchive:
				offset, seen := streamOffsets[dest.Name]
				if !seen {
					if stream := s.streams[dest.Name]; stream != nil {
						offset = stream.offset
					}
				}
				offset++
				streamOffsets[dest.Name] = offset
				m.Stream = dest.Name
				m.Offset = offset
				m.Status = MessagePersisted
			}
			out = append(out, m)
		}
	}
	return out, nil
}

func (s *MemoryStore) appendAtomic(ctx context.Context, entries []AppendEntry, collect, owned bool) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	entries = append([]AppendEntry(nil), entries...)
	for i := range entries {
		tenant, err := resolveTenant(ctx, entries[i].Message.TenantID)
		if err != nil {
			return nil, err
		}
		entries[i].Message.TenantID = tenant
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validateAtomicLocked(entries); err != nil {
		return nil, err
	}
	var out []Message
	if collect {
		out = make([]Message, 0, len(entries))
	}
	for _, entry := range entries {
		stored, err := s.appendLockedCollect(entry.Message, entry.Destinations, collect, owned, false)
		if err != nil {
			return nil, err
		}
		if collect {
			out = append(out, stored...)
		}
	}
	return out, nil
}

func (s *MemoryStore) appendRecoveredAtomic(entries []AppendEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendRecoveredAtomicLocked(entries)
}

func (s *MemoryStore) appendRecoveredAtomicLocked(entries []AppendEntry) error {
	if err := s.validateRecoveredAtomicLocked(entries); err != nil {
		return err
	}
	for _, entry := range entries {
		if _, err := s.appendLockedCollect(entry.Message, entry.Destinations, false, false, true); err != nil {
			return err
		}
	}
	return nil
}

// appendRecoveredAtomicPending applies entries like appendRecoveredAtomic but
// marks them pending until commitPending is called.
func (s *MemoryStore) appendRecoveredAtomicPending(entries []AppendEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validateRecoveredAtomicLocked(entries); err != nil {
		return err
	}
	if s.pending == nil {
		s.pending = make(map[string]struct{}, len(entries))
	}
	for _, entry := range entries {
		if _, err := s.appendLockedCollect(entry.Message, entry.Destinations, false, false, true); err != nil {
			return err
		}
		s.pending[entry.Message.ID] = struct{}{}
	}
	return nil
}

func (s *MemoryStore) commitPending(entries []AppendEntry) {
	s.mu.Lock()
	for _, entry := range entries {
		delete(s.pending, entry.Message.ID)
	}
	s.mu.Unlock()
}

func (s *MemoryStore) isPendingLocked(id string) bool {
	if len(s.pending) == 0 {
		return false
	}
	_, ok := s.pending[id]
	return ok
}

func (s *MemoryStore) validateAtomicLocked(entries []AppendEntry) error {
	if s.closed {
		return ErrClosed
	}
	var seenDedup, seenIdemp map[string]struct{}
	seenMessageIDs := make(map[string]struct{}, len(entries))
	pendingProducers := make(map[string]ProducerState)
	var pendingDepth map[string]int
	now := time.Now()
	for _, entry := range entries {
		if entry.Message.ID == "" {
			return errf(ErrInvalidMessage, "message id required")
		}
		if id := entry.Message.DeduplicationID; id != "" {
			id = tenantScopedKey(entry.Message.TenantID, id)
			if seenDedup == nil {
				seenDedup = make(map[string]struct{})
			}
			if _, ok := seenDedup[id]; ok {
				return ErrDuplicateMessage
			}
			seenDedup[id] = struct{}{}
			if until, ok := s.dedup[id]; ok && until.After(now) {
				return ErrDuplicateMessage
			}
		}
		if key := entry.Message.IdempotencyKey; key != "" {
			key = tenantScopedKey(entry.Message.TenantID, key)
			if seenIdemp == nil {
				seenIdemp = make(map[string]struct{})
			}
			if _, ok := seenIdemp[key]; ok {
				return ErrDuplicateMessage
			}
			seenIdemp[key] = struct{}{}
			if existing := s.idemp[key]; existing != "" {
				return ErrDuplicateMessage
			}
		}
		if producerID := entry.Message.ProducerID; producerID != "" && entry.Message.ProducerSequence != nil {
			producerID = producerStateKey(entry.Message.TenantID, producerID)
			state, ok := pendingProducers[producerID]
			if !ok {
				state = s.producerSeq[producerID]
			}
			if err := validateProducerSequence(state, entry.Message); err != nil {
				return err
			}
			pendingProducers[producerID] = advanceProducerState(state, entry.Message)
		}
		destinations := entry.Destinations
		if len(destinations) == 0 {
			destinations = []Destination{{Kind: DestinationTopic, Name: entry.Message.Topic}}
		}
		if err := s.validateAppendMessageIDsLocked(entry.Message, destinations, seenMessageIDs); err != nil {
			return err
		}
		if err := s.validateDestinationsLocked(entry.Message, destinations); err != nil {
			return err
		}
		for _, d := range destinations {
			if d.Kind != DestinationQueue && d.Kind != DestinationDLQ {
				continue
			}
			q := s.queues[d.Name]
			if q == nil || q.cfg.MaxDepth <= 0 {
				continue
			}
			if pendingDepth == nil {
				pendingDepth = make(map[string]int)
			}
			pendingDepth[d.Name]++
			if q.depth+s.reservedQueueDepth[d.Name]+pendingDepth[d.Name] > q.cfg.MaxDepth && q.cfg.Backpressure != BackpressureDropOldest && q.cfg.Backpressure != BackpressureDLQ && q.cfg.Backpressure != BackpressureDropNewest {
				return ErrBackpressure
			}
		}
	}
	return nil
}

// validateAppendMessageIDsLocked checks every ID that appendLockedCollect will
// install, including IDs generated for fan-out copies. The caller holds s.mu.
func (s *MemoryStore) validateAppendMessageIDsLocked(msg Message, destinations []Destination, seen map[string]struct{}) error {
	copyNo := 0
	for _, destination := range destinations {
		if destination.Name == "" {
			continue
		}
		id := msg.ID
		if copyNo > 0 {
			id = msg.ID + ":copy:" + itoa(copyNo)
		}
		copyNo++
		if seen != nil {
			if _, duplicate := seen[id]; duplicate {
				return ErrDuplicateMessage
			}
		}
		if _, exists := s.messages[id]; exists {
			return ErrDuplicateMessage
		}
		if _, exists := s.cold[id]; exists {
			return ErrDuplicateMessage
		}
		if seen != nil {
			seen[id] = struct{}{}
		}
	}
	return nil
}

func (s *MemoryStore) validateDestinationsLocked(message Message, destinations []Destination) error {
	for _, destination := range destinations {
		if destination.Name == "" {
			return errf(ErrInvalidMessage, "destination name required")
		}
		switch destination.Kind {
		case DestinationQueue, DestinationDLQ, DestinationStream, DestinationArchive:
		case DestinationTopic:
			if topic := s.topics[destination.Name]; topic != nil {
				if topic.cfg.Paused || topic.state == QueuePaused {
					return ErrPaused
				}
				if message.Partition < 0 || message.Partition >= topic.cfg.Partitions {
					return errf(ErrInvalidMessage, "partition %d outside topic %q range [0,%d)", message.Partition, destination.Name, topic.cfg.Partitions)
				}
			}
		default:
			return errf(ErrInvalidMessage, "unsupported destination kind %q", destination.Kind)
		}
	}
	return nil
}

// Lease leases up to req.Limit messages.
//
// The returned Messages share their Payload, Headers and Metadata with the stored
// message; only the struct fields differ. Treat those three as read-only. Use Get
// for a deep copy when the caller intends to modify them.
func (s *MemoryStore) Lease(ctx context.Context, req LeaseRequest) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	// req.TenantID is caller-supplied. A tenant-scoped credential must not be
	// able to lease another tenant's messages by naming that tenant here.
	tenant, err := resolveTenant(ctx, req.TenantID)
	if err != nil {
		return nil, err
	}
	req.TenantID = tenant
	if req.Limit <= 0 {
		req.Limit = 1
	}
	if req.VisibilityTimeout <= 0 {
		req.VisibilityTimeout = 30 * time.Second
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[req.Queue]
	if !ok {
		return nil, ErrQueueNotFound
	}
	if q.state == QueuePaused {
		return nil, ErrPaused
	}
	// Nothing retained means nothing leasable: depth is only decremented when a
	// message leaves the queue. Returning here skips the result allocation and
	// the head-advance scan, which is the part that actually costs anything on
	// an idle queue. The lock is still taken, deliberately. Promoting this to a
	// read-lock fast path was measured and rejected: it lets many idle pollers
	// hammer RWMutex.readerCount, and publisher throughput collapsed roughly
	// tenfold under a tight poll loop for a twenty percent gain on the poll
	// itself. Shrinking the critical section is the fix, not relaxing it.
	if q.depth <= 0 {
		return nil, nil
	}
	out := make([]Message, 0, minInt(req.Limit, q.depth))

	if !q.hasPriority {
		for i := q.head; i < len(q.ids) && len(out) < req.Limit; i++ {
			v := s.scanViewLocked(q.ids[i])
			if !v.exists || v.queue != req.Queue || isTerminalQueueStatus(v.status) {
				continue
			}
			if !tenantAllowed(ctx, v.tenant) || (req.TenantID != "" && v.tenant != req.TenantID) {
				continue
			}
			if v.cold && v.expiresAt.IsZero() && !v.availableAt.IsZero() && v.availableAt.After(now) {
				continue // scheduled for later; no need to decode
			}
			m := s.msgLocked(q.ids[i]) // promotes a cold message we are about to inspect or lease
			if m == nil {
				continue
			}
			if !m.ExpiresAt.IsZero() && now.After(m.ExpiresAt) {
				m.Status = MessageExpired
				m.LeaseToken = ""
				m.LeaseUntil = time.Time{}
				if q.depth > 0 {
					q.depth--
				}
				s.addHistoryLocked(m.ID, MessageExpired, "expired", req.Queue, "", "ttl expired", req.ConsumerID, "")
				continue
			}
			if !isLeaseableQueueStatus(m.Status) || (!m.AvailableAt.IsZero() && m.AvailableAt.After(now)) {
				continue
			}
			if req.Accept != nil && !req.Accept(cloneMessage(*m)) {
				continue
			}
			s.leaseMessageLocked(m, req, now)
			out = append(out, sharedMessage(*m))
		}
		s.advanceQueueHeadLocked(q)
		return out, nil
	}

	type candidate struct{ idx, priority int }
	candidates := make([]candidate, 0, minInt(req.Limit, q.depth))
	for i := q.head; i < len(q.ids); i++ {
		v := s.scanViewLocked(q.ids[i])
		if !v.exists || v.queue != req.Queue || isTerminalQueueStatus(v.status) {
			continue
		}
		if req.TenantID != "" && v.tenant != req.TenantID {
			continue
		}
		if v.cold && v.expiresAt.IsZero() && req.Accept == nil {
			// Rank by the summary and promote only messages that win a slot, so
			// scanning a large priority backlog does not decode all of it.
			if !v.availableAt.IsZero() && v.availableAt.After(now) {
				continue
			}
			if len(candidates) < req.Limit {
				candidates = append(candidates, candidate{i, v.priority})
				for k := len(candidates) - 1; k > 0 && candidates[k].priority > candidates[k-1].priority; k-- {
					candidates[k], candidates[k-1] = candidates[k-1], candidates[k]
				}
			} else if v.priority > candidates[len(candidates)-1].priority {
				candidates[len(candidates)-1] = candidate{i, v.priority}
				for k := len(candidates) - 1; k > 0 && candidates[k].priority > candidates[k-1].priority; k-- {
					candidates[k], candidates[k-1] = candidates[k-1], candidates[k]
				}
			}
			continue
		}
		m := s.msgLocked(q.ids[i])
		if m == nil {
			continue
		}
		if !m.ExpiresAt.IsZero() && now.After(m.ExpiresAt) {
			m.Status = MessageExpired
			m.LeaseToken = ""
			m.LeaseUntil = time.Time{}
			if q.depth > 0 {
				q.depth--
			}
			s.addHistoryLocked(m.ID, MessageExpired, "expired", req.Queue, "", "ttl expired", req.ConsumerID, "")
			continue
		}
		if !isLeaseableQueueStatus(m.Status) || (!m.AvailableAt.IsZero() && m.AvailableAt.After(now)) {
			continue
		}
		if req.Accept != nil && !req.Accept(cloneMessage(*m)) {
			continue
		}
		if len(candidates) < req.Limit {
			candidates = append(candidates, candidate{i, m.Priority})
			for k := len(candidates) - 1; k > 0 && candidates[k].priority > candidates[k-1].priority; k-- {
				candidates[k], candidates[k-1] = candidates[k-1], candidates[k]
			}
		} else if m.Priority > candidates[len(candidates)-1].priority {
			candidates[len(candidates)-1] = candidate{i, m.Priority}
			for k := len(candidates) - 1; k > 0 && candidates[k].priority > candidates[k-1].priority; k-- {
				candidates[k], candidates[k-1] = candidates[k-1], candidates[k]
			}
		}
	}
	for _, c := range candidates {
		m := s.msgLocked(q.ids[c.idx])
		if m == nil {
			continue
		}
		s.leaseMessageLocked(m, req, now)
		out = append(out, sharedMessage(*m))
	}
	s.advanceQueueHeadLocked(q)
	return out, nil
}

func isLeaseableQueueStatus(status MessageStatus) bool {
	switch status {
	case MessageQueued, MessageScheduled, MessageAvailable, MessageRetryScheduled, MessageDeadLettered:
		return true
	default:
		return false
	}
}

func isTerminalQueueStatus(status MessageStatus) bool {
	switch status {
	case MessageCompleted, MessagePurged, MessageExpired, MessageMoved, MessageCancelled:
		return true
	default:
		return false
	}
}

func (s *MemoryStore) leaseMessageLocked(m *Message, req LeaseRequest, now time.Time) {
	m.Status = MessageLeased
	m.ConsumerID = req.ConsumerID
	m.ConsumerGroup = req.ConsumerGroup
	m.LeaseToken = newIDLocked(s, "lease")
	m.LeaseUntil = now.Add(req.VisibilityTimeout)
	s.addHistoryLocked(m.ID, MessageLeased, "leased", req.Queue, req.ConsumerID, "", req.ConsumerID, "")
	s.noteLeasedLocked(m)
}

// prepareLease computes the set of messages that would be leased for the given
// request—including assigning lease tokens and updated statuses—without
// mutating any visible in-memory state. Durable stores use this to capture the
// exact post-lease message set for the WAL record before applying it.
func (s *MemoryStore) prepareLease(ctx context.Context, req LeaseRequest) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	// Same tenant-scope rule as Lease: req.TenantID is caller-supplied, so
	// resolve it against the credential before filtering.
	tenant, err := resolveTenant(ctx, req.TenantID)
	if err != nil {
		return nil, err
	}
	req.TenantID = tenant
	if req.Limit <= 0 {
		req.Limit = 1
	}
	if req.VisibilityTimeout <= 0 {
		req.VisibilityTimeout = 30 * time.Second
	}
	now := time.Now()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	q, ok := s.queues[req.Queue]
	if !ok {
		return nil, ErrQueueNotFound
	}
	if q.state == QueuePaused {
		return nil, ErrPaused
	}
	out := make([]Message, 0, minInt(req.Limit, q.depth))
	for i := q.head; i < len(q.ids) && len(out) < req.Limit; i++ {
		v := s.scanViewLocked(q.ids[i])
		if !v.exists || v.queue != req.Queue || isTerminalQueueStatus(v.status) {
			continue
		}
		if req.TenantID != "" && v.tenant != req.TenantID {
			continue
		}
		if !v.expiresAt.IsZero() && now.After(v.expiresAt) {
			continue
		}
		if v.cold && !v.availableAt.IsZero() && v.availableAt.After(now) {
			continue
		}
		m := s.peekMsg(q.ids[i]) // read-only: a cold message is decoded to a temporary copy
		if m == nil {
			continue
		}
		if !isLeaseableQueueStatus(m.Status) || (!m.AvailableAt.IsZero() && m.AvailableAt.After(now)) {
			continue
		}
		if req.Accept != nil && !req.Accept(cloneMessage(*m)) {
			continue
		}
		// Copy the struct and assign the lease fields without touching the live
		// record. Payload and maps are shared under the read-only contract that
		// Lease documents; applyLease only rewrites scalar fields on the live
		// message, and the WAL encoder only reads.
		clone := sharedMessage(*m)
		clone.Status = MessageLeased
		clone.ConsumerID = req.ConsumerID
		clone.ConsumerGroup = req.ConsumerGroup
		clone.LeaseToken = newPreparedLeaseToken() // deterministic; not newIDLocked
		clone.LeaseUntil = now.Add(req.VisibilityTimeout)
		out = append(out, clone)
	}
	return out, nil
}

// applyLease applies the pre-computed lease state (from prepareLease) to the
// in-memory index. It must only be called after the WAL record has been synced.
func (s *MemoryStore) applyLease(ctx context.Context, prepared []Message, req LeaseRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[req.Queue]
	if !ok {
		return ErrQueueNotFound
	}
	for _, prep := range prepared {
		m, ok := s.msgLockedOK(prep.ID)
		if !ok {
			continue // message was concurrently removed; skip
		}
		if m.Status != prep.Status || !isLeaseableQueueStatus(m.Status) {
			// Status changed between prepare and apply (e.g., concurrent lease or ack).
			// The WAL record already committed the lease; restore the prepared state.
		}
		m.Status = prep.Status
		m.ConsumerID = prep.ConsumerID
		m.ConsumerGroup = prep.ConsumerGroup
		m.LeaseToken = prep.LeaseToken
		m.LeaseUntil = prep.LeaseUntil
		s.noteLeasedLocked(m)
		s.addHistoryLocked(m.ID, MessageLeased, "leased", req.Queue, req.ConsumerID, "", req.ConsumerID, "")
	}
	s.advanceQueueHeadLocked(q)
	return nil
}

// newPreparedLeaseToken generates a lease token using crypto/rand without
// holding the store lock. Called by prepareLease before WAL write.
func newPreparedLeaseToken() string {
	buf := make([]byte, 12)
	_, _ = cryptorand.Read(buf)
	return "lease-" + hex.EncodeToString(buf)
}

func (s *MemoryStore) Ack(ctx context.Context, req AckRequest) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.msgLocked(req.MessageID); m != nil && !tenantAllowed(ctx, m.TenantID) {
		return ErrUnauthorized
	}
	return s.ackLocked(req)
}

func (s *MemoryStore) ackLocked(req AckRequest) error {
	m, ok := s.msgLockedOK(req.MessageID)
	if !ok {
		if _, completed := s.completed[req.MessageID]; completed {
			return nil
		}
		return ErrMessageNotFound
	}
	if m.Status == MessageCompleted {
		return nil
	}
	if m.LeaseToken != "" && (req.LeaseToken == "" || m.LeaseToken != req.LeaseToken) {
		return ErrLeaseLost
	}
	m.Status = MessageCompleted
	m.LeaseToken = ""
	m.LeaseUntil = time.Time{}
	s.removeFromQueueLocked(m.Queue, m.ID)
	// A consumer waiting on this queue may have been blocked by depth; freeing a
	// slot can make it publishable again.
	s.notifyQueueReadyLocked(m.Queue)
	s.addHistoryLocked(m.ID, MessageCompleted, "acked", req.Queue, "", "", req.ConsumerID, "")
	if !s.retainCompleted {
		s.addCompletedTombstoneLocked(m.ID)
		delete(s.messages, m.ID)
		delete(s.history, m.ID)
	}
	return nil
}

func (s *MemoryStore) AckBatch(ctx context.Context, reqs []AckRequest) []error {
	errs := make([]error, len(reqs))
	select {
	case <-ctx.Done():
		for i := range errs {
			errs[i] = ctx.Err()
		}
		return errs
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range reqs {
		if m := s.msgLocked(reqs[i].MessageID); m != nil && !tenantAllowed(ctx, m.TenantID) {
			errs[i] = ErrUnauthorized
		} else {
			errs[i] = s.ackLocked(reqs[i])
		}
	}
	return errs
}

func (s *MemoryStore) validateAckLease(ctx context.Context, req AckRequest) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.peekMsgOK(req.MessageID)
	if !ok {
		if _, completed := s.completed[req.MessageID]; completed {
			return nil
		}
		return ErrMessageNotFound
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return ErrUnauthorized
	}
	if m.LeaseToken != "" {
		if req.LeaseToken == "" || m.LeaseToken != req.LeaseToken {
			return ErrLeaseLost
		}
	}
	return nil
}

func (s *MemoryStore) validateNackLease(ctx context.Context, req NackRequest) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.peekMsgOK(req.MessageID)
	if !ok {
		return ErrMessageNotFound
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return ErrUnauthorized
	}
	if m.LeaseToken != "" {
		if req.LeaseToken == "" || m.LeaseToken != req.LeaseToken {
			return ErrLeaseLost
		}
	}
	return nil
}

// validateExtendLease validates the lease extension request (read-only) and
// returns a snapshot of the current message so durable stores can capture
// the post-extension state for the WAL record before applying to memory.
func (s *MemoryStore) validateExtendLease(ctx context.Context, req LeaseRequest) (Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.peekMsgOK(req.MessageID)
	if !ok {
		return Message{}, ErrMessageNotFound
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return Message{}, ErrUnauthorized
	}
	if m.LeaseToken != req.LeaseToken {
		return Message{}, ErrLeaseLost
	}
	return cloneMessage(*m), nil
}

func (s *MemoryStore) Nack(ctx context.Context, req NackRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.msgLockedOK(req.MessageID)
	if !ok {
		return ErrMessageNotFound
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return ErrUnauthorized
	}
	if m.LeaseToken != "" {
		if req.LeaseToken == "" || m.LeaseToken != req.LeaseToken {
			return ErrLeaseLost
		}
	}
	if req.Action == NackDLQ || req.Action == NackReject {
		dlq := req.DLQ
		if dlq == "" {
			dlq = m.Queue + ".dlq"
		}
		if target := s.queues[dlq]; target != nil && target.cfg.MaxDepth > 0 && target.depth+s.reservedQueueDepth[dlq] >= target.cfg.MaxDepth {
			return ErrBackpressure
		}
	}
	if req.IncrementAttempt {
		m.Attempts++
	}
	m.LastError = req.Error
	m.LeaseToken = ""
	m.LeaseUntil = time.Time{}
	// A nacked message becomes leasable again, so wake anyone waiting on it.
	defer s.notifyQueueReadyLocked(m.Queue)
	switch req.Action {
	case NackDLQ, NackReject:
		dlq := req.DLQ
		if dlq == "" {
			dlq = m.Queue + ".dlq"
		}
		sourceQueue := m.Queue
		s.removeFromQueueLocked(sourceQueue, m.ID)
		m.OriginalQueue = firstNonEmpty(m.OriginalQueue, sourceQueue)
		m.Queue = dlq
		m.Status = MessageDeadLettered
		m.DeadLetterReason = req.Reason
		if _, ok := s.queues[dlq]; !ok {
			s.queues[dlq] = &memoryQueue{cfg: QueueConfig{Name: dlq}, state: QueueActive, ready: make(chan struct{}, 1)}
		}
		dlqQueue := s.queues[dlq]
		dlqQueue.ids = append(dlqQueue.ids, m.ID)
		dlqQueue.depth++
		if source := s.queues[sourceQueue]; source != nil {
			s.advanceQueueHeadLocked(source)
		}
		s.addHistoryLocked(m.ID, MessageDeadLettered, "dead_lettered", req.Queue, dlq, req.Reason, req.ConsumerID, req.Error)
	case NackRetry:
		m.Status = MessageRetryScheduled
		m.AvailableAt = time.Now().Add(req.Delay)
		s.addHistoryLocked(m.ID, MessageRetryScheduled, "retry_scheduled", req.Queue, req.Queue, req.Reason, req.ConsumerID, req.Error)
	default:
		m.Status = MessageQueued
		m.AvailableAt = time.Now().Add(req.Delay)
		s.addHistoryLocked(m.ID, MessageQueued, "nacked", req.Queue, req.Queue, req.Reason, req.ConsumerID, req.Error)
	}
	return nil
}

func (s *MemoryStore) ExtendLease(ctx context.Context, req LeaseRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.msgLockedOK(req.MessageID)
	if !ok {
		return ErrMessageNotFound
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return ErrUnauthorized
	}
	if m.LeaseToken != req.LeaseToken {
		return ErrLeaseLost
	}
	if req.VisibilityTimeout <= 0 {
		req.VisibilityTimeout = 30 * time.Second
	}
	m.LeaseUntil = time.Now().Add(req.VisibilityTimeout)
	s.addHistoryLocked(m.ID, MessageLeased, "lease_extended", m.Queue, req.ConsumerID, "", req.ConsumerID, "")
	return nil
}

func (s *MemoryStore) Update(ctx context.Context, msg Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.msgLockedOK(msg.ID)
	if !ok {
		return ErrMessageNotFound
	}
	if !tenantAllowed(ctx, existing.TenantID) {
		return ErrUnauthorized
	}
	tenant, err := resolveTenant(ctx, msg.TenantID)
	if err != nil || tenant != existing.TenantID {
		return ErrUnauthorized
	}
	msg.TenantID = tenant
	preserveActiveLease(&msg, existing)
	m := cloneMessage(msg)
	s.messages[msg.ID] = &m
	s.noteLeasedLocked(s.messages[msg.ID])
	s.addHistoryLocked(m.ID, m.Status, "updated", m.Queue, "", "", m.ConsumerID, m.LastError)
	return nil
}

func (s *MemoryStore) UpdateBatch(ctx context.Context, messages []Message) []error {
	errs := make([]error, len(messages))
	select {
	case <-ctx.Done():
		for i := range errs {
			errs[i] = ctx.Err()
		}
		return errs
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range messages {
		msg := messages[i]
		existing, ok := s.msgLockedOK(msg.ID)
		if !ok {
			errs[i] = ErrMessageNotFound
			continue
		}
		if !tenantAllowed(ctx, existing.TenantID) {
			errs[i] = ErrUnauthorized
			continue
		}
		tenant, err := resolveTenant(ctx, msg.TenantID)
		if err != nil || tenant != existing.TenantID {
			errs[i] = ErrUnauthorized
			continue
		}
		msg.TenantID = tenant
		preserveActiveLease(&msg, existing)
		m := cloneMessage(msg)
		s.messages[msg.ID] = &m
		s.noteLeasedLocked(s.messages[msg.ID])
		s.addHistoryLocked(m.ID, m.Status, "updated", m.Queue, "", "", m.ConsumerID, m.LastError)
	}
	return errs
}

// A status/progress update must not restore an old lease deadline from the
// consumer's message copy or replace the broker-owned lease identity.
func preserveActiveLease(message *Message, current *Message) {
	if message == nil || current == nil || current.LeaseToken == "" || !isInFlightLeaseStatus(current.Status) {
		return
	}
	message.LeaseToken = current.LeaseToken
	message.LeaseUntil = current.LeaseUntil
	message.ConsumerID = current.ConsumerID
	message.ConsumerGroup = current.ConsumerGroup
}

func (s *MemoryStore) Get(ctx context.Context, id string) (Message, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.peekMsgOK(id)
	if !ok || s.isPendingLocked(id) {
		return Message{}, false, nil
	}
	if !tenantAllowed(ctx, m.TenantID) {
		return Message{}, false, ErrUnauthorized
	}
	return cloneMessage(*m), true, nil
}

func (s *MemoryStore) History(ctx context.Context, id string) ([]MessageHistory, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if m := s.peekMsg(id); m != nil && !tenantAllowed(ctx, m.TenantID) {
		return nil, ErrUnauthorized
	}
	h := s.history[id]
	out := append([]MessageHistory(nil), h...)
	return out, nil
}

func (s *MemoryStore) ListQueue(ctx context.Context, name string, limit int) ([]Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.queues[name]
	if !ok {
		return nil, ErrQueueNotFound
	}
	if limit <= 0 || limit > q.depth {
		limit = q.depth
	}
	out := make([]Message, 0, limit)
	for _, id := range q.ids[q.head:] {
		if len(out) >= limit {
			break
		}
		message := s.peekMsg(id)
		if message == nil || message.Queue != name || isTerminalQueueStatus(message.Status) || !tenantAllowed(ctx, message.TenantID) {
			continue
		}
		out = append(out, cloneMessage(*message))
	}
	return out, nil
}

func (s *MemoryStore) ListDLQ(ctx context.Context, name string, limit int) ([]Message, error) {
	return s.ListQueue(ctx, name, limit)
}

// QueueReadyCount counts tenant-visible, unleased messages without cloning
// queue payloads. Scheduled and retry-scheduled messages remain ready in the
// queue even when their availability time is in the future.
func (s *MemoryStore) QueueReadyCount(ctx context.Context, name string) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.queues[name]
	if !ok {
		return 0, ErrQueueNotFound
	}
	count := 0
	for _, id := range q.ids[q.head:] {
		message := s.peekMsg(id)
		if message == nil || message.Queue != name || !isLeaseableQueueStatus(message.Status) || !tenantAllowed(ctx, message.TenantID) {
			continue
		}
		count++
	}
	return count, nil
}

// ListTopic returns the retained messages of a topic in publish order.
//
// Topics previously had no read path at all: ListQueue is queue-only and there was
// no topic equivalent, so a message published to a topic could not be read back,
// replayed or backfilled through the API, and topic retention grew unbounded with
// nothing able to consume it. Publishing to a topic is therefore not the same as a
// retained log, and callers needing replay should read a stream.
func (s *MemoryStore) ListTopic(ctx context.Context, name string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 100
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.topics[name]
	if !ok {
		return nil, errf(ErrTopicNotFound, "topic %q not found", name)
	}
	out := make([]Message, 0, minInt(limit, len(t.ids)))
	for _, id := range t.ids {
		if len(out) >= limit {
			break
		}
		m, ok := s.peekMsgOK(id)
		if !ok || m == nil {
			continue
		}
		if !tenantAllowed(ctx, m.TenantID) {
			continue
		}
		out = append(out, cloneMessage(*m))
	}
	return out, nil
}

// ReadTopic returns retained topic messages published after afterID, in publish
// order. It is the read side for topics, mirroring ReadStream, so a topic can be
// consumed from where a previous reader stopped rather than only from the start.
func (s *MemoryStore) ReadTopic(ctx context.Context, name, afterID string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 100
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.topics[name]
	if !ok {
		return nil, errf(ErrTopicNotFound, "topic %q not found", name)
	}
	start := 0
	if afterID != "" {
		found := false
		for i, id := range t.ids {
			if id == afterID {
				message, exists := s.peekMsgOK(id)
				if !exists || message == nil || !tenantAllowed(ctx, message.TenantID) {
					return nil, ErrCursorExpired
				}
				start = i + 1
				found = true
				break
			}
		}
		if !found {
			if message, exists := s.peekMsgOK(afterID); exists && message != nil && tenantAllowed(ctx, message.TenantID) {
				for otherName, otherTopic := range s.topics {
					if otherName == name {
						continue
					}
					for _, id := range otherTopic.ids {
						if id == afterID {
							return nil, ErrInvalidMessage
						}
					}
				}
			}
			return nil, ErrCursorExpired
		}
	}
	out := make([]Message, 0, minInt(limit, len(t.ids)-start))
	for _, id := range t.ids[start:] {
		if len(out) >= limit {
			break
		}
		m, ok := s.peekMsgOK(id)
		if !ok || m == nil || !tenantAllowed(ctx, m.TenantID) {
			continue
		}
		out = append(out, cloneMessage(*m))
	}
	return out, nil
}

func (s *MemoryStore) Move(ctx context.Context, req MoveRequest) (MoveResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.moveLocked(ctx, req, nil, false)
}

func (s *MemoryStore) moveLocked(ctx context.Context, req MoveRequest, plannedIDs map[string]string, requirePlan bool) (MoveResult, error) {
	res := MoveResult{Destination: req.Destination, DryRun: req.DryRun}
	ids := s.resolveMoveIDsLocked(req)
	for _, id := range ids {
		m, ok := s.msgLockedOK(id)
		if !ok || !s.moveSourceMatchesLocked(req, m) {
			res.Skipped++
			continue
		}
		if !tenantAllowed(ctx, m.TenantID) {
			res.Skipped++
			continue
		}
		if !filterMessage(*m, req.Filter) {
			res.Skipped++
			continue
		}
		if moveIsSelfTransfer(req) {
			res.Skipped++
			continue
		}
		if req.DestinationType == DestinationQueue || req.DestinationType == DestinationDLQ {
			if destination := s.queues[req.Destination]; destination != nil && destination.cfg.MaxDepth > 0 && destination.depth+s.reservedQueueDepth[req.Destination] >= destination.cfg.MaxDepth {
				// A move must not bypass the destination queue's admission cap.
				// Skip instead of applying drop policies: the source remains intact
				// so a later pass can retry once the destination has capacity.
				res.Skipped++
				continue
			}
		}
		if req.DryRun && (req.Mode == MoveCopy || req.Mode == MoveReplay) {
			copyID := plannedIDs[id]
			if copyID == "" {
				copyID = s.copyTargetIDLocked(id, req)
			}
			if s.hasMsgLocked(copyID) {
				res.Skipped++
				continue
			}
		}
		res.MessageIDs = append(res.MessageIDs, id)
		if req.DryRun {
			if req.Mode == MoveCopy || req.Mode == MoveReplay {
				res.Copied++
			} else {
				res.Moved++
			}
			continue
		}
		newID := id
		isCopy := req.Mode == MoveCopy || req.Mode == MoveReplay
		if isCopy {
			// A copy needs its own id, because the source keeps the original and
			// both live in s.messages at once. Generate one that is a pure function
			// of (source id, destination) so that retrying the migration computes
			// the same id and can recognise work it already did.
			//
			// Previously every attempt minted a fresh sequential id, so a retried
			// copy or replay silently duplicated every message in the batch.
			newID = plannedIDs[id]
			if newID == "" {
				if requirePlan {
					return res, fmt.Errorf("replicated move: missing planned ID for %s", id)
				}
				newID = s.copyTargetIDLocked(id, req)
			}
			// Already copied by an earlier attempt of this migration.
			if s.hasMsgLocked(newID) {
				res.Skipped++
				res.DestinationMessageIDs = append(res.DestinationMessageIDs, newID)
				continue
			}
		} else if !req.PreserveID {
			newID = plannedIDs[id]
			if newID == "" {
				if requirePlan {
					return res, fmt.Errorf("replicated move: missing planned ID for %s", id)
				}
				newID = s.nextMoveIDLocked(id, req.Mode)
			}
		}
		clone := cloneMessage(*m)
		if newID != m.ID {
			clone.ParentID = firstNonEmpty(clone.ParentID, m.ID)
		}
		clone.ID = newID
		clone.LeaseToken = ""
		clone.LeaseUntil = time.Time{}
		if req.ResetAttempts {
			clone.Attempts = 0
			clone.Redeliveries = 0
		}
		if req.ResetError {
			clone.LastError = ""
			clone.DeadLetterReason = ""
		}
		if !req.PreserveOffset {
			clone.Offset = 0
		}
		d := Destination{Kind: req.DestinationType, Name: req.Destination}
		s.appendCloneLocked(clone, d, req, &res)
		res.DestinationMessageIDs = append(res.DestinationMessageIDs, newID)
		if req.Mode != MoveCopy && req.Mode != MoveReplay {
			s.removeFromSourceLocked(req.SourceType, req.Source, id)
			m.Status = MessageMoved
			s.addHistoryLocked(id, MessageMoved, "moved", req.Source, req.Destination, req.Reason, req.Actor, "")
		}
	}
	return res, nil
}

// copyTargetIDLocked derives the id a copied message takes at its destination.
//
// It is a pure function of the source id, the mode and the destination, and it
// deliberately does not search for a free slot. "This id is already taken" is the
// signal the caller uses to recognise that an earlier attempt of the same migration
// already did the work, so probing for a free alternative here would turn every
// retry into a fresh duplicate.
//
// Source ids are unique within a store, so the derived id is too. If something
// else already occupies it, the copy is skipped rather than duplicated, which is
// the safe direction to fail.
func (s *MemoryStore) copyTargetIDLocked(sourceID string, req MoveRequest) string {
	id := sourceID + "@" + string(req.Mode)
	if req.Destination != "" {
		id += "@" + req.Destination
	}
	return id
}

func (s *MemoryStore) prepareMove(ctx context.Context, req MoveRequest) (map[string]string, MoveResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := MoveResult{Destination: req.Destination, DryRun: req.DryRun}
	planned := make(map[string]string)
	ids := s.resolveMoveIDsLocked(req)
	projectedDepth, maxDepth := 0, 0
	if req.DestinationType == DestinationQueue || req.DestinationType == DestinationDLQ {
		if destination := s.queues[req.Destination]; destination != nil {
			projectedDepth, maxDepth = destination.depth, destination.cfg.MaxDepth
		}
	}
	for _, id := range ids {
		message, ok := s.peekMsgOK(id)
		if !ok || !s.moveSourceMatchesLocked(req, message) || !tenantAllowed(ctx, message.TenantID) || !filterMessage(*message, req.Filter) {
			res.Skipped++
			continue
		}
		if moveIsSelfTransfer(req) {
			res.Skipped++
			continue
		}
		if maxDepth > 0 && projectedDepth >= maxDepth {
			res.Skipped++
			continue
		}
		if req.Mode == MoveCopy || req.Mode == MoveReplay {
			copyID := s.copyTargetIDLocked(id, req)
			if s.hasMsgLocked(copyID) {
				res.Skipped++
				res.DestinationMessageIDs = append(res.DestinationMessageIDs, copyID)
				continue
			}
			planned[id] = copyID
			res.DestinationMessageIDs = append(res.DestinationMessageIDs, copyID)
		} else if !req.PreserveID && !req.DryRun {
			planned[id] = s.nextMoveIDLocked(id, req.Mode)
			res.DestinationMessageIDs = append(res.DestinationMessageIDs, planned[id])
		} else if req.PreserveID {
			res.DestinationMessageIDs = append(res.DestinationMessageIDs, id)
		}
		res.MessageIDs = append(res.MessageIDs, id)
		if req.DryRun {
			if req.Mode == MoveCopy || req.Mode == MoveReplay {
				res.Copied++
			} else {
				res.Moved++
			}
		} else if req.Mode == MoveCopy || req.Mode == MoveReplay {
			res.Copied++
		} else {
			res.Moved++
		}
		if req.DestinationType == DestinationQueue || req.DestinationType == DestinationDLQ {
			projectedDepth++
		}
	}
	return planned, res, nil
}

// nextMoveIDLocked derives IDs from replicated state rather than wall-clock
// time. Replaying the same WAL/Raft command at the same log position therefore
// produces the same ID on every node and after restart.
func (s *MemoryStore) nextMoveIDLocked(sourceID string, mode MoveMode) string {
	prefix := sourceID + ":" + string(mode) + ":"
	sequence := 0
	for id := range s.messages {
		if strings.HasPrefix(id, prefix) {
			sequence++
		}
	}
	for id := range s.cold {
		if strings.HasPrefix(id, prefix) {
			sequence++
		}
	}
	for {
		candidate := prefix + itoa(sequence)
		if !s.hasMsgLocked(candidate) {
			return candidate
		}
		sequence++
	}
}

func (s *MemoryStore) applyMovePlan(ctx context.Context, operationID string, req MoveRequest, plannedIDs map[string]string) (MoveResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if result, ok := s.moveOps[operationID]; ok {
		return result, nil
	}
	result, err := s.moveLocked(ctx, req, plannedIDs, true)
	if err == nil {
		s.moveOps[operationID] = result
		if _, seen := s.moveSeen[operationID]; !seen {
			s.moveSeen[operationID] = struct{}{}
			s.moveOrder = append(s.moveOrder, operationID)
			s.moveOrderAt = append(s.moveOrderAt, time.Now())
		}
	}
	return result, err
}

func (s *MemoryStore) applyBackpressureLocked(q *memoryQueue, queue string, incoming *Message) (bool, error) {
	policy := q.cfg.Backpressure
	if policy == "" {
		policy = BackpressureReject
	}
	switch policy {
	case BackpressureDropOldest:
		for i := q.head; i < len(q.ids); i++ {
			id := q.ids[i]
			old := s.msgLocked(id)
			if old == nil || isTerminalQueueStatus(old.Status) {
				continue
			}
			if old.Status == MessageLeased || old.Status == MessageProcessing || old.Status == MessageProgressing {
				continue
			}
			old.Status = MessagePurged
			old.LeaseToken = ""
			old.LeaseUntil = time.Time{}
			if q.depth > 0 {
				q.depth--
			}
			s.addHistoryLocked(id, MessagePurged, "backpressure_drop_oldest", queue, "", "queue full", "", "")
			s.advanceQueueHeadLocked(q)
			return false, nil
		}
		return false, ErrBackpressure
	case BackpressureDropNewest:
		incoming.Queue = queue
		incoming.Status = MessagePurged
		s.messages[incoming.ID] = incoming
		s.noteLeasedLocked(s.messages[incoming.ID])
		s.addHistoryLocked(incoming.ID, MessagePurged, "backpressure_drop_newest", queue, "", "queue full", "", "")
		return true, nil
	case BackpressureDLQ:
		dlq := q.cfg.DLQ
		if dlq == "" {
			dlq = queue + ".dlq"
		}
		if target := s.queues[dlq]; target != nil && target.cfg.MaxDepth > 0 && target.depth+s.reservedQueueDepth[dlq] >= target.cfg.MaxDepth {
			return false, ErrBackpressure
		}
		if _, ok := s.queues[dlq]; !ok {
			s.queues[dlq] = &memoryQueue{cfg: QueueConfig{Name: dlq, VisibilityTimeout: q.cfg.VisibilityTimeout, RetryPolicy: q.cfg.RetryPolicy}, state: QueueActive, ready: make(chan struct{}, 1)}
		}
		incoming.OriginalQueue = firstNonEmpty(incoming.OriginalQueue, queue)
		incoming.Queue = dlq
		incoming.Status = MessageDeadLettered
		incoming.DeadLetterReason = "backpressure"
		s.messages[incoming.ID] = incoming
		s.noteLeasedLocked(s.messages[incoming.ID])
		dlqQueue := s.queues[dlq]
		dlqQueue.ids = append(dlqQueue.ids, incoming.ID)
		dlqQueue.depth++
		s.addHistoryLocked(incoming.ID, MessageDeadLettered, "backpressure_dlq", queue, dlq, "queue full", "", "")
		return true, nil
	case BackpressureBlock, BackpressureSpillDisk, BackpressureReject:
		fallthrough
	default:
		return false, ErrBackpressure
	}
}

func (s *MemoryStore) appendCloneLocked(m Message, d Destination, req MoveRequest, res *MoveResult) {
	switch d.Kind {
	case DestinationQueue, DestinationDLQ:
		if _, ok := s.queues[d.Name]; !ok {
			s.queues[d.Name] = &memoryQueue{cfg: QueueConfig{Name: d.Name}, state: QueueActive, ready: make(chan struct{}, 1)}
		}
		m.Queue = d.Name
		if d.Kind == DestinationDLQ {
			m.Status = MessageDeadLettered
		} else if m.AvailableAt.After(time.Now()) {
			m.Status = MessageScheduled
		} else {
			m.Status = MessageQueued
		}
		s.messages[m.ID] = &m
		s.noteLeasedLocked(s.messages[m.ID])
		q := s.queues[d.Name]
		q.ids = append(q.ids, m.ID)
		q.depth++
		q.notifyReady()
		if m.Priority != 0 {
			q.hasPriority = true
		}
	case DestinationTopic:
		if _, ok := s.topics[d.Name]; !ok {
			s.topics[d.Name] = &memoryTopic{cfg: TopicConfig{Name: d.Name, Partitions: 1}, state: QueueActive}
		}
		m.Topic = d.Name
		m.Status = MessagePersisted
		s.messages[m.ID] = &m
		s.noteLeasedLocked(s.messages[m.ID])
		s.topics[d.Name].ids = append(s.topics[d.Name].ids, m.ID)
	case DestinationStream, DestinationArchive:
		if _, ok := s.streams[d.Name]; !ok {
			s.streams[d.Name] = &memoryStream{cfg: StreamConfig{Name: d.Name, Partitions: 1}}
		}
		st := s.streams[d.Name]
		st.offset++
		m.Stream = d.Name
		m.Offset = st.offset
		m.Status = MessagePersisted
		s.messages[m.ID] = &m
		s.noteLeasedLocked(s.messages[m.ID])
		st.ids = append(st.ids, m.ID)
	}
	if req.Mode == MoveCopy || req.Mode == MoveReplay {
		res.Copied++
	} else {
		res.Moved++
	}
	s.addHistoryLocked(m.ID, m.Status, string(req.Mode), req.Source, req.Destination, req.Reason, req.Actor, "")
}

func (s *MemoryStore) PauseQueue(ctx context.Context, name string) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot pause a shared queue")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[name]
	if !ok {
		return ErrQueueNotFound
	}
	q.state = QueuePaused
	return nil
}

// queueExists reports whether a queue is currently declared. Durable stores use
// it to validate before appending a control-plane WAL record, so a typo'd queue
// name cannot leave a record that fails on replay.
// QueueReady returns a channel that receives when the named queue may have
// leasable work, closing the poll-interval floor on pickup latency.
//
// The send is coalescing and never blocks, so a publisher pays one non-blocking
// channel operation. The signal is advisory: a waiter must re-read the store, and
// a nil channel means the store does not support it, in which case the caller
// falls back to polling. Callers must hold s.mu.
func (s *MemoryStore) QueueReady(name string) <-chan struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.queues[name]
	if !ok {
		return nil
	}
	// Never allocate here. The channel identity has to be stable for the life of
	// the queue, otherwise a waiter could hold a channel that no publish ever
	// signals, and creating one under a read lock would be a write under it.
	return q.ready
}

// QueueSignaler is implemented by stores that can wake a waiting consumer as soon
// as a message becomes available. The durable stores embed *MemoryStore, so they
// satisfy it without extra code.
type QueueSignaler interface {
	QueueReady(name string) <-chan struct{}
}

func (s *MemoryStore) queueExists(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.queues[name]
	return ok
}

// queueMaxDepth reports the queue's configured depth limit, or 0 when the queue
// is undeclared or unlimited. Callers must use this instead of reading
// MemoryStore.queues directly: the map is mutated by DeclareQueue and by every
// append destination, so an unsynchronized read is a data race.
func (s *MemoryStore) queueMaxDepth(name string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if q, ok := s.queues[name]; ok {
		return q.cfg.MaxDepth
	}
	return 0
}

// queueDepth reports how many messages a queue currently retains, in O(1).
// The value is an upper bound: the head cursor skips terminal entries without
// decrementing the count, so a caller enforcing a depth limit fires marginally
// early rather than overrunning it.
func (s *MemoryStore) queueDepth(name string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if q, ok := s.queues[name]; ok {
		return q.depth
	}
	return 0
}

func (s *MemoryStore) reserveQueueCapacity(token string, entries []AppendEntry) error {
	if token == "" {
		return errf(ErrInvalidMessage, "queue capacity reservation token required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	needed := make(map[string]int)
	for name, count := range s.queueCapacityNeedsLocked(entries) {
		q := s.queues[name]
		if q == nil {
			return ErrQueueNotFound
		}
		if q.cfg.MaxDepth > 0 {
			needed[name] = count
		}
	}
	if existing, ok := s.queueReservations[token]; ok {
		if equalQueueReservations(existing, needed) {
			return nil
		}
		return ErrTransactionConflict
	}
	for name, count := range needed {
		q := s.queues[name]
		if q.depth+s.reservedQueueDepth[name]+count > q.cfg.MaxDepth {
			return ErrBackpressure
		}
	}
	if len(needed) == 0 {
		return nil
	}
	if s.queueReservations == nil {
		s.queueReservations = make(map[string]map[string]int)
	}
	if s.reservedQueueDepth == nil {
		s.reservedQueueDepth = make(map[string]int)
	}
	s.queueReservations[token] = needed
	for name, count := range needed {
		s.reservedQueueDepth[name] += count
	}
	return nil
}

// queueCapacityNeedsLocked counts only outputs that have not already been
// recovered into the store. Raft can replay a committed transaction resolution
// after the partition WAL has recovered its append; those entries need no new
// queue slots and must remain idempotent.
func (s *MemoryStore) queueCapacityNeedsLocked(entries []AppendEntry) map[string]int {
	needed := make(map[string]int)
	for _, entry := range entries {
		if entry.Message.ID != "" && s.hasMsgLocked(entry.Message.ID) {
			continue
		}
		destinations := entry.Destinations
		if len(destinations) == 0 && entry.Message.Topic != "" {
			destinations = []Destination{{Kind: DestinationTopic, Name: entry.Message.Topic}}
		}
		for _, destination := range destinations {
			if destination.Kind == DestinationQueue || destination.Kind == DestinationDLQ {
				needed[destination.Name]++
			}
		}
	}
	return needed
}

func equalQueueReservations(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for name, count := range a {
		if b[name] != count {
			return false
		}
	}
	return true
}

func (s *MemoryStore) releaseQueueCapacity(token string) {
	s.mu.Lock()
	s.releaseQueueCapacityLocked(token)
	s.mu.Unlock()
}

func (s *MemoryStore) releaseQueueCapacityLocked(token string) map[string]int {
	reserved := s.queueReservations[token]
	delete(s.queueReservations, token)
	for name, count := range reserved {
		remaining := s.reservedQueueDepth[name] - count
		if remaining <= 0 {
			delete(s.reservedQueueDepth, name)
		} else {
			s.reservedQueueDepth[name] = remaining
		}
	}
	return reserved
}

func (s *MemoryStore) appendReservedAtomic(token string, entries []AppendEntry) error {
	_, err := s.appendReservedAtomicCollect(token, entries)
	return err
}

func (s *MemoryStore) appendReservedAtomicCollect(token string, entries []AppendEntry) ([]Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	needed := make(map[string]int)
	for name, count := range s.queueCapacityNeedsLocked(entries) {
		if q := s.queues[name]; q != nil && q.cfg.MaxDepth > 0 {
			needed[name] = count
		}
	}
	reserved, hadReservation := s.queueReservations[token]
	if !equalQueueReservations(reserved, needed) {
		return nil, fmt.Errorf("staged append does not match its queue capacity reservation")
	}
	if err := s.validateRecoveredAtomicLocked(entries); err != nil {
		return nil, err
	}
	if hadReservation {
		reserved = s.releaseQueueCapacityLocked(token)
	}
	// Recovered atomic appends use replay semantics: entries already applied
	// before a crash return their stored messages, while missing entries are
	// installed once and return their commit-time values.
	results := make([]Message, 0, len(entries))
	for _, entry := range entries {
		stored, err := s.appendLockedCollect(entry.Message, entry.Destinations, true, false, true)
		if err != nil {
			if hadReservation {
				s.queueReservations[token] = reserved
				for name, count := range reserved {
					s.reservedQueueDepth[name] += count
				}
			}
			return nil, err
		}
		results = append(results, stored...)
	}
	return results, nil
}

func (s *MemoryStore) validateRecoveredAtomicLocked(entries []AppendEntry) error {
	if s.closed {
		return ErrClosed
	}
	seenMessageIDs := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry.Message.ID != "" && s.hasMsgLocked(entry.Message.ID) {
			continue
		}
		if entry.Message.ID == "" {
			return errf(ErrInvalidMessage, "message id required")
		}
		destinations := entry.Destinations
		if len(destinations) == 0 {
			destinations = []Destination{{Kind: DestinationTopic, Name: entry.Message.Topic}}
		}
		if err := s.validateAppendMessageIDsLocked(entry.Message, destinations, seenMessageIDs); err != nil {
			return err
		}
		if err := s.validateDestinationsLocked(entry.Message, destinations); err != nil {
			return err
		}
	}
	return nil
}

func (s *MemoryStore) restoreQueueCapacityReservations(reservations map[string][]AppendEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	queueReservations := make(map[string]map[string]int)
	reservedQueueDepth := make(map[string]int)
	for token, entries := range reservations {
		if token == "" {
			return fmt.Errorf("invalid empty queue capacity reservation token")
		}
		needed := s.queueCapacityNeedsLocked(entries)
		for name, count := range needed {
			q := s.queues[name]
			if q == nil {
				return fmt.Errorf("invalid queue capacity reservation for %q", name)
			}
			if q.cfg.MaxDepth <= 0 {
				delete(needed, name)
				continue
			}
			if q.depth+reservedQueueDepth[name]+count > q.cfg.MaxDepth {
				return fmt.Errorf("invalid queue capacity reservation for %q", name)
			}
		}
		if len(needed) > 0 {
			queueReservations[token] = needed
			for name, count := range needed {
				reservedQueueDepth[name] += count
			}
		}
	}
	s.queueReservations = queueReservations
	s.reservedQueueDepth = reservedQueueDepth
	return nil
}

// QueueDepthReporter exposes the O(1) queue depth and limit needed to enforce
// backpressure. The durable stores embed *MemoryStore, so they satisfy this
// without extra code; that matters because a concrete type assertion against
// *MemoryStore silently skipped backpressure on every WAL, segmented and
// distributed store.
type QueueDepthReporter interface {
	queueMaxDepth(name string) int
	queueDepth(name string) int
}

var _ QueueDepthReporter = (*MemoryStore)(nil)
var _ QueueDepthReporter = (*BinaryFileWALStore)(nil)
var _ QueueDepthReporter = (*FileWALStore)(nil)
var _ QueueDepthReporter = (*SegmentedWALStore)(nil)

func (s *MemoryStore) ResumeQueue(ctx context.Context, name string) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot resume a shared queue")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[name]
	if !ok {
		return ErrQueueNotFound
	}
	q.state = QueueActive
	return nil
}

func (s *MemoryStore) PurgeQueue(ctx context.Context, name string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[name]
	if !ok {
		return 0, ErrQueueNotFound
	}
	n := 0
	for _, id := range q.ids[q.head:] {
		if slot, isCold := s.cold[id]; isCold {
			// Cold messages are queued and live; a purge removes them outright
			// (compact storage never retains purged messages, which are terminal).
			if slot.queue != name || !tenantAllowed(ctx, slot.tenant) {
				continue
			}
			delete(s.cold, id)
			delete(s.history, id)
			if s.retainCompleted {
				// Keep the same observable result as the hot path: a purged,
				// retained message stays addressable by id.
				m := decodeCold(id, slot)
				m.Status = MessagePurged
				s.messages[id] = &m
				s.addHistoryLocked(id, MessagePurged, "purged", name, "", "queue purge", "", "")
			}
			n++
			continue
		}
		if m := s.messages[id]; m != nil && m.Queue == name && !isTerminalQueueStatus(m.Status) {
			if !tenantAllowed(ctx, m.TenantID) {
				continue
			}
			m.Status = MessagePurged
			m.LeaseToken = ""
			m.LeaseUntil = time.Time{}
			s.addHistoryLocked(id, MessagePurged, "purged", name, "", "queue purge", "", "")
			if !s.retainCompleted {
				delete(s.messages, id)
				delete(s.history, id)
			}
			n++
		}
	}
	if !hasRestrictedTenantScope(ctx) {
		q.head = len(q.ids)
		q.depth = 0
		q.hasPriority = false
		q.state = QueuePurged
	} else {
		q.depth -= n
		if q.depth < 0 {
			q.depth = 0
		}
		s.advanceQueueHeadLocked(q)
	}
	return n, nil
}

func (s *MemoryStore) ReadStream(ctx context.Context, req StreamReadRequest) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	if req.Limit <= 0 {
		req.Limit = 100
	}
	tenant, err := resolveTenant(ctx, req.TenantID)
	if err != nil {
		return nil, err
	}
	req.TenantID = tenant
	s.mu.RLock()
	defer s.mu.RUnlock()
	stream, ok := s.streams[req.Stream]
	if !ok {
		return nil, ErrStreamNotFound
	}
	after := req.AfterOffset
	if after == 0 && req.ConsumerGroup != "" {
		if groups := s.offsets[req.Stream]; groups != nil {
			after = groups[offsetGroupKey(req.TenantID, req.ConsumerGroup)]
		}
	}
	// Start from the hint and walk back to the true boundary. Entries are ordered
	// by offset, so the first entry at or before the hint that still exceeds
	// "after" marks the boundary; everything before it is at or below "after" and
	// cannot match. The walk is what keeps the hint honest, so a stale hint costs
	// a few steps rather than correctness. A hint that is too far forward walks
	// back to the start, which is the same O(n) work the previous unconditional
	// scan did, so this is never slower than before.
	start := int(stream.readHint.Load())
	if start > len(stream.ids) {
		start = len(stream.ids)
	}
	if start < 0 {
		start = 0
	}
	for start > 0 {
		m := s.messages[stream.ids[start-1]]
		// Entries are ordered by offset, so every index at or after the boundary
		// also exceeds "after". Step back while the previous entry still
		// qualifies, and stop at the first that does not. A removed entry counts
		// as qualifying: over-scanning is harmless because the forward loop skips
		// it, whereas stopping short would silently drop messages.
		if m != nil && m.Offset <= after {
			break
		}
		start--
	}
	out := make([]Message, 0, minInt(req.Limit, len(stream.ids)-start))
	consumed := start
	for i := start; i < len(stream.ids); i++ {
		id := stream.ids[i]
		m := s.messages[id]
		if m == nil || s.isPendingLocked(id) {
			continue
		}
		if m.Offset <= after {
			continue
		}
		if !tenantAllowed(ctx, m.TenantID) || (req.TenantID != "" && m.TenantID != req.TenantID) {
			continue
		}
		out = append(out, cloneMessage(*m))
		consumed = i + 1
		if len(out) >= req.Limit {
			break
		}
	}
	if int64(consumed) > stream.readHint.Load() {
		stream.readHint.Store(int64(consumed))
	}
	return out, nil
}

func (s *MemoryStore) CommitOffset(ctx context.Context, commit OffsetCommit) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if commit.Stream == "" || commit.ConsumerGroup == "" {
		return errf(ErrInvalidMessage, "stream and consumer group required")
	}
	tenant, err := resolveTenant(ctx, commit.TenantID)
	if err != nil {
		return err
	}
	commit.TenantID = tenant
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.streams[commit.Stream]; !ok {
		return ErrStreamNotFound
	}
	s.commitOffsetLocked(commit)
	return nil
}

func (s *MemoryStore) commitOffsetLocked(commit OffsetCommit) {
	if s.offsets[commit.Stream] == nil {
		s.offsets[commit.Stream] = map[string]uint64{}
	}
	group := offsetGroupKey(commit.TenantID, commit.ConsumerGroup)
	if commit.Offset > s.offsets[commit.Stream][group] {
		s.offsets[commit.Stream][group] = commit.Offset
	}
}

func prepareOffsetAppendRequest(ctx context.Context, commit OffsetCommit, entries []AppendEntry) (OffsetCommit, []AppendEntry, string, error) {
	if commit.Stream == "" || commit.ConsumerGroup == "" {
		return OffsetCommit{}, nil, "", errf(ErrInvalidMessage, "stream and consumer group required")
	}
	tenant, err := resolveTenant(ctx, commit.TenantID)
	if err != nil {
		return OffsetCommit{}, nil, "", err
	}
	commit.TenantID = tenant
	entries = append([]AppendEntry(nil), entries...)
	for i := range entries {
		tenant, err := resolveTenant(ctx, entries[i].Message.TenantID)
		if err != nil {
			return OffsetCommit{}, nil, "", err
		}
		entries[i].Message.TenantID = tenant
	}
	if commit.TransactionID == "" {
		return commit, entries, "", nil
	}
	fingerprintInput := struct {
		Offset  OffsetCommit  `json:"offset"`
		Entries []AppendEntry `json:"entries"`
	}{Offset: commit, Entries: entries}
	fingerprintInput.Offset.TransactionID = ""
	b, err := json.Marshal(fingerprintInput)
	if err != nil {
		return OffsetCommit{}, nil, "", err
	}
	digest := sha256.Sum256(b)
	return commit, entries, hex.EncodeToString(digest[:]), nil
}

func cloneOffsetAppendTransaction(in OffsetAppendTransaction) OffsetAppendTransaction {
	out := in
	out.Messages = compactOffsetAppendMessages(in.Messages)
	out.Outputs = append([]OffsetAppendOutputReference(nil), in.Outputs...)
	return out
}

func compactOffsetAppendMessages(messages []Message) []Message {
	out := make([]Message, len(messages))
	for i := range messages {
		out[i] = compactOffsetAppendMessage(messages[i])
	}
	return out
}

func compactOffsetAppendMessage(message Message) Message {
	return Message{
		ID: message.ID, ParentID: message.ParentID, Topic: message.Topic, Queue: message.Queue,
		Stream: message.Stream, Partition: message.Partition, Offset: message.Offset, Status: message.Status,
		TenantID: message.TenantID, CreatedAt: message.CreatedAt,
	}
}

func (s *MemoryStore) offsetAppendResultLocked(summaries []Message) []Message {
	out := make([]Message, len(summaries))
	for i, summary := range summaries {
		if message := s.messages[summary.ID]; message != nil {
			out[i] = cloneMessage(*message)
			continue
		}
		if slot, ok := s.cold[summary.ID]; ok {
			out[i] = decodeCold(summary.ID, slot)
			continue
		}
		out[i] = cloneMessage(summary)
	}
	return out
}

func (s *MemoryStore) offsetAppendTransactionLocked(commit OffsetCommit, fingerprint string) (OffsetAppendTransaction, bool, error) {
	if commit.TransactionID == "" {
		return OffsetAppendTransaction{}, false, nil
	}
	record, ok := s.offsetTx[tenantScopedKey(commit.TenantID, commit.TransactionID)]
	if !ok {
		return OffsetAppendTransaction{}, false, nil
	}
	if record.Fingerprint != fingerprint {
		return OffsetAppendTransaction{}, false, ErrTransactionConflict
	}
	result := cloneOffsetAppendTransaction(record)
	result.Messages = s.offsetAppendResultLocked(record.Messages)
	return result, true, nil
}

func (s *MemoryStore) lookupOffsetAppendTransaction(commit OffsetCommit, fingerprint string) (OffsetAppendTransaction, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.offsetAppendTransactionLocked(commit, fingerprint)
}

// updateOffsetAppendTransactionResult refreshes committed stream offsets in a
// transaction's durable retry result. Callers replicate this mutation through
// the partition state machine after output participants commit.
func (s *MemoryStore) updateOffsetAppendTransactionResult(commit OffsetCommit, fingerprint string, messages []Message) error {
	if commit.TransactionID == "" || fingerprint == "" {
		return ErrTransactionConflict
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantScopedKey(commit.TenantID, commit.TransactionID)
	transaction, ok := s.offsetTx[key]
	if !ok || transaction.Fingerprint != fingerprint || validateOffsetAppendResult(transaction.Messages, messages) != nil {
		return ErrTransactionConflict
	}
	for i, actual := range messages {
		cached := transaction.Messages[i]
		if cached.Stream != "" {
			transaction.Messages[i].Offset = actual.Offset
		}
	}
	s.offsetTx[key] = transaction
	return nil
}

func validateOffsetAppendResult(prepared, actual []Message) error {
	if len(prepared) != len(actual) {
		return ErrTransactionConflict
	}
	for i, message := range actual {
		prior := prepared[i]
		if message.ID == "" || message.ID != prior.ID || message.Stream != prior.Stream || message.Partition != prior.Partition {
			return ErrTransactionConflict
		}
		if prior.Stream != "" && message.Offset < prior.Offset {
			return ErrTransactionConflict
		}
	}
	return nil
}

func (s *MemoryStore) recordOffsetAppendTransactionLocked(commit OffsetCommit, transaction OffsetAppendTransaction) {
	if commit.TransactionID == "" {
		return
	}
	if s.offsetTx == nil {
		s.offsetTx = make(map[string]OffsetAppendTransaction)
	}
	if len(s.offsetTx) >= offsetAppendTransactionsMax {
		var oldestKey string
		var oldestAt time.Time
		for key, record := range s.offsetTx {
			if oldestKey == "" || record.CreatedAt.Before(oldestAt) || (record.CreatedAt.Equal(oldestAt) && key < oldestKey) {
				oldestKey, oldestAt = key, record.CreatedAt
			}
		}
		delete(s.offsetTx, oldestKey)
	}
	transaction = cloneOffsetAppendTransaction(transaction)
	s.offsetTx[tenantScopedKey(commit.TenantID, commit.TransactionID)] = transaction
}

const offsetAppendTransactionsMax = 4096

// CommitOffsetAndAppend applies the checkpoint and produced batch under one
// store lock. This is the in-memory atomicity primitive used by persistent
// adapters after their combined WAL/database transaction is durable.
func (s *MemoryStore) CommitOffsetAndAppend(ctx context.Context, commit OffsetCommit, entries []AppendEntry) ([]Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	commit, entries, fingerprint, err := prepareOffsetAppendRequest(ctx, commit, entries)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.streams[commit.Stream]; !ok {
		return nil, ErrStreamNotFound
	}
	if transaction, found, err := s.offsetAppendTransactionLocked(commit, fingerprint); err != nil {
		return nil, err
	} else if found {
		return transaction.Messages, nil
	}
	if err := s.validateAtomicLocked(entries); err != nil {
		return nil, err
	}
	out := make([]Message, 0, len(entries))
	for _, entry := range entries {
		stored, err := s.appendLockedCollect(entry.Message, entry.Destinations, true, false, false)
		if err != nil {
			return nil, err
		}
		out = append(out, stored...)
	}
	s.commitOffsetLocked(commit)
	s.recordOffsetAppendTransactionLocked(commit, OffsetAppendTransaction{Fingerprint: fingerprint, Messages: out, CreatedAt: time.Now()})
	return out, nil
}

// appendRecoveredOffsetAtomic applies a combined durable record during WAL
// replay. The caller holds the store's durable write serialization lock.
func (s *MemoryStore) appendRecoveredOffsetAtomic(entries []AppendEntry, commit OffsetCommit, transaction OffsetAppendTransaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if transaction.Fingerprint != "" {
		if _, found, err := s.offsetAppendTransactionLocked(commit, transaction.Fingerprint); err != nil {
			return err
		} else if found {
			return nil
		}
	}
	for _, entry := range entries {
		if _, err := s.appendLockedCollect(entry.Message, entry.Destinations, false, false, true); err != nil {
			return err
		}
	}
	s.commitOffsetLocked(commit)
	if transaction.Fingerprint != "" {
		s.recordOffsetAppendTransactionLocked(commit, transaction)
	}
	return nil
}

func (s *MemoryStore) ConsumerOffset(ctx context.Context, commit OffsetCommit) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if commit.Stream == "" || commit.ConsumerGroup == "" {
		return 0, errf(ErrInvalidMessage, "stream and consumer group required")
	}
	tenant, err := resolveTenant(ctx, commit.TenantID)
	if err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.streams[commit.Stream]; !ok {
		return 0, ErrStreamNotFound
	}
	if s.offsets[commit.Stream] == nil {
		return 0, nil
	}
	return s.offsets[commit.Stream][offsetGroupKey(tenant, commit.ConsumerGroup)], nil
}

// ConsumerOffsets returns committed offsets for a stream. If tenantID is
// empty and the caller is unrestricted, tenant-qualified groups are returned
// with a tenant\x00group key to keep same-named groups distinct.
func (s *MemoryStore) ConsumerOffsets(ctx context.Context, stream, tenantID string) (map[string]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stream == "" {
		return nil, errf(ErrInvalidMessage, "stream required")
	}
	tenant, err := resolveTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.streams[stream]; !ok {
		return nil, ErrStreamNotFound
	}
	result := make(map[string]uint64)
	for stored, offset := range s.offsets[stream] {
		storedTenant, group, encoded := parseTenantScopedKey(stored)
		if !encoded {
			legacy := legacyOffsetCommit(OffsetCommit{ConsumerGroup: stored})
			storedTenant, group = legacy.TenantID, legacy.ConsumerGroup
		}
		if !tenantAllowed(ctx, storedTenant) || (tenant != "" && storedTenant != tenant) {
			continue
		}
		key := group
		if tenant == "" {
			key = displayOffsetGroup(storedTenant, group, stored)
		}
		result[key] = offset
	}
	return result, nil
}

func offsetGroupKey(tenant, group string) string {
	return tenantScopedKey(tenant, group)
}

// durableOffsetCommit resolves the tenant before persistence. New WAL records
// carry TenantID explicitly; legacy records are decoded through
// legacyOffsetCommit during replay.
func durableOffsetCommit(ctx context.Context, commit OffsetCommit) (OffsetCommit, error) {
	tenant, err := resolveTenant(ctx, commit.TenantID)
	if err != nil {
		return OffsetCommit{}, err
	}
	commit.TenantID = tenant
	return commit, nil
}

// legacyOffsetCommit decodes offsets written before WAL records carried the
// tenant as a separate field. The legacy delimiter format is inherently
// ambiguous when either component contains NUL, so only old records can retain
// that limitation.
func legacyOffsetCommit(commit OffsetCommit) OffsetCommit {
	if commit.TenantID == "" {
		if tenant, group, ok := strings.Cut(commit.ConsumerGroup, "\x00"); ok {
			commit.TenantID = tenant
			commit.ConsumerGroup = group
		}
	}
	return commit
}

func (s *MemoryStore) Stats(ctx context.Context) (StoreStats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := StoreStats{Queues: map[string]int{}, Topics: map[string]int{}, Streams: map[string]int{}, Offsets: map[string]map[string]uint64{}, DLQ: map[string]int{}}
	for _, m := range s.messages {
		if !tenantAllowed(ctx, m.TenantID) {
			continue
		}
		st.Messages++
		if isInFlightLeaseStatus(m.Status) {
			st.Leased++
		}
		if m.Status == MessageDeadLettered {
			st.DeadLetter++
		}
	}
	for _, slot := range s.cold {
		if tenantAllowed(ctx, slot.tenant) {
			st.Messages++
		}
	}
	for name, q := range s.queues {
		count := 0
		for _, id := range q.ids[q.head:] {
			if v := s.scanViewLocked(id); v.exists && tenantAllowed(ctx, v.tenant) {
				count++
			}
		}
		if count > 0 || !hasRestrictedTenantScope(ctx) {
			st.Queues[name] = count
			if strings.Contains(name, ".dlq") || strings.HasSuffix(name, "dlq") {
				st.DLQ[name] = count
			}
		}
	}
	for name, t := range s.topics {
		// Deliberately not visibleMessageCountLocked: that helper requires
		// Offset > after, but topic messages carry no stream offset, so with
		// after=0 every topic counted 0 while ListTopic returned its messages.
		count := s.retainedTopicCountLocked(ctx, t.ids)
		if count > 0 || !hasRestrictedTenantScope(ctx) {
			st.Topics[name] = count
		}
	}
	for name, sm := range s.streams {
		count := s.visibleMessageCountLocked(ctx, sm.ids, 0, "")
		if count > 0 || !hasRestrictedTenantScope(ctx) {
			st.Streams[name] = count
		}
	}
	for stream, groups := range s.offsets {
		for group, offset := range groups {
			visible, ok := visibleOffsetGroup(ctx, group)
			if !ok {
				continue
			}
			if st.Offsets[stream] == nil {
				st.Offsets[stream] = map[string]uint64{}
			}
			st.Offsets[stream][visible] = offset
		}
	}
	return st, nil
}

func (s *MemoryStore) SweepLeases(ctx context.Context, now time.Time) (int, error) {
	// The sweeper runs on a timer whether or not anything is in flight, so the
	// common case is expiring nothing. Deciding that under leasedMu alone keeps
	// an idle broker from taking the store write lock once per interval, which
	// would stall publishers for no reason. nextSweepFull is still called exactly
	// once per sweep so the periodic full-scan cadence is unchanged, and a full
	// sweep always runs because it is what catches leases missing from the index.
	full := s.nextSweepFull()
	if !full && s.leasedCount() == 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, m := range s.leasedCandidatesLocked(full) {
		if isInFlightLeaseStatus(m.Status) && !m.LeaseUntil.IsZero() && now.After(m.LeaseUntil) {
			m.Status = MessageQueued
			m.LeaseToken = ""
			m.LeaseUntil = time.Time{}
			m.Redeliveries++
			s.addHistoryLocked(m.ID, MessageQueued, "lease_expired", m.Queue, "", "visibility timeout", m.ConsumerID, "")
			s.dropLeased(m.ID)
			s.notifyQueueReadyLocked(m.Queue)
			n++
		}
	}
	return n, nil
}

// prepareSweepLeases returns the exact post-expiry records without mutating
// the store. Replicated stores commit this deterministic set before applying it
// on every node, avoiding independent wall-clock sweeps that can diverge.
func (s *MemoryStore) prepareSweepLeases(ctx context.Context, now time.Time) ([]Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	var expired []Message
	for _, current := range s.leasedCandidatesLocked(s.nextSweepFull()) {
		if !isInFlightLeaseStatus(current.Status) || current.LeaseUntil.IsZero() || !now.After(current.LeaseUntil) {
			continue
		}
		message := cloneMessage(*current)
		message.Status = MessageQueued
		message.LeaseToken = ""
		message.LeaseUntil = time.Time{}
		message.Redeliveries++
		expired = append(expired, message)
	}
	return expired, nil
}

// applySweepLeases applies a prepared lease-expiry set to the in-memory index.
// Durable stores must persist the prepared set first (see the WAL stores'
// SweepLeases), then call this, so a crash between the two is recovered by
// replaying the WAL record rather than losing the un-lease.
func (s *MemoryStore) applySweepLeases(messages []Message) int {
	if len(messages) == 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, prepared := range messages {
		m := s.messages[prepared.ID]
		if m == nil || !isInFlightLeaseStatus(m.Status) {
			continue
		}
		m.Status = prepared.Status
		s.dropLeased(m.ID)
		m.LeaseToken = ""
		m.LeaseUntil = time.Time{}
		m.Redeliveries = prepared.Redeliveries
		s.addHistoryLocked(m.ID, MessageQueued, "lease_expired", m.Queue, "", "visibility timeout", m.ConsumerID, "")
		n++
	}
	return n
}

func (s *MemoryStore) Close() error { s.mu.Lock(); s.closed = true; s.mu.Unlock(); return nil }

// Cleanup removes expired dedup entries, stale idempotency keys, and truncates
// history slices to prevent unbounded memory growth. Should be called periodically.
func (s *MemoryStore) Cleanup(maxHistoryPerMessage int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	// Purge expired dedup entries.
	for k, until := range s.dedup {
		if now.After(until) {
			delete(s.dedup, k)
		}
	}
	// Purge idempotency keys for messages that no longer exist.
	for k, msgID := range s.idemp {
		if !s.hasMsgLocked(msgID) {
			delete(s.idemp, k)
		}
	}
	// Truncate history slices to prevent unbounded growth.
	if maxHistoryPerMessage <= 0 {
		maxHistoryPerMessage = 100
	}
	for id, hist := range s.history {
		if len(hist) > maxHistoryPerMessage {
			s.history[id] = hist[len(hist)-maxHistoryPerMessage:]
		}
	}
	// Prune move results. moveOps is keyed by a caller-supplied operation id, so
	// it grew without bound and nothing reclaimed it: unlike dedup and idemp,
	// which this method already pruned, a move result stays valid forever. That
	// is an unbounded leak on any workload that moves or reroutes messages in a
	// loop. Drop the oldest first, and bound the retention window so a caller that
	// never returns still cannot accumulate indefinitely.
	s.pruneMoveOpsLocked()
}

// moveOpsMax bounds the retained move-operation results.
const moveOpsMax = 4096

// moveOpsTTL bounds how long a move result stays retrievable.
const moveOpsTTL = time.Hour

// pruneMoveOpsLocked drops expired and excess move-operation results. The caller
// must hold s.mu.
func (s *MemoryStore) pruneMoveOpsLocked() {
	if len(s.moveOrder) == 0 {
		return
	}
	cut := 0
	now := time.Now()
	for cut < len(s.moveOrder) {
		id := s.moveOrder[cut]
		if _, ok := s.moveSeen[id]; !ok {
			cut++
			continue
		}
		if cut < len(s.moveOrderAt) && now.Sub(s.moveOrderAt[cut]) < moveOpsTTL && len(s.moveOps) <= moveOpsMax {
			break
		}
		delete(s.moveOps, id)
		delete(s.moveSeen, id)
		cut++
	}
	if cut == 0 {
		return
	}
	s.moveOrder = append([]string(nil), s.moveOrder[cut:]...)
	if len(s.moveOrderAt) >= cut {
		s.moveOrderAt = append([]time.Time(nil), s.moveOrderAt[cut:]...)
	}
}

// StreamLag returns the consumer lag (messages behind) for a given stream and consumer group.
func (s *MemoryStore) StreamLag(stream, consumerGroup string) (uint64, error) {
	return s.StreamLagContext(context.Background(), stream, consumerGroup, "")
}

// StreamLagContext returns the number of messages visible to the caller after
// its committed offset. Counting visible records avoids including traffic from
// another tenant in the reported lag.
func (s *MemoryStore) StreamLagContext(ctx context.Context, stream, consumerGroup, tenantID string) (uint64, error) {
	tenant, err := resolveTenant(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.streams[stream]
	if !ok {
		return 0, ErrStreamNotFound
	}
	committed := uint64(0)
	if groups := s.offsets[stream]; groups != nil {
		committed = groups[offsetGroupKey(tenant, consumerGroup)]
	}
	return uint64(s.visibleMessageCountLocked(ctx, st.ids, committed, tenant)), nil
}

// StreamLagAll returns the consumer lag for all consumer groups on a stream.
func (s *MemoryStore) StreamLagAll(stream string) (map[string]uint64, error) {
	return s.StreamLagAllContext(context.Background(), stream, "")
}

func (s *MemoryStore) StreamLagAllContext(ctx context.Context, stream, tenantID string) (map[string]uint64, error) {
	tenant, err := resolveTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.streams[stream]
	if !ok {
		return nil, ErrStreamNotFound
	}
	result := make(map[string]uint64)
	if groups := s.offsets[stream]; groups != nil {
		for stored, committed := range groups {
			group, visible := visibleOffsetGroup(ctx, stored)
			if !visible {
				continue
			}
			if tenant != "" && stored != offsetGroupKey(tenant, group) {
				continue
			}
			result[group] = uint64(s.visibleMessageCountLocked(ctx, st.ids, committed, tenant))
		}
	}
	return result, nil
}

// StreamHeadOffset returns the latest offset for a stream.
func (s *MemoryStore) StreamHeadOffset(stream string) (uint64, error) {
	return s.StreamHeadOffsetContext(context.Background(), stream, "")
}

func (s *MemoryStore) StreamHeadOffsetContext(ctx context.Context, stream, tenantID string) (uint64, error) {
	tenant, err := resolveTenant(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.streams[stream]
	if !ok {
		return 0, ErrStreamNotFound
	}
	if tenant == "" && !hasRestrictedTenantScope(ctx) {
		return st.offset, nil
	}
	var head uint64
	for _, id := range st.ids {
		m := s.messages[id]
		if m != nil && tenantAllowed(ctx, m.TenantID) && (tenant == "" || m.TenantID == tenant) && m.Offset > head {
			head = m.Offset
		}
	}
	return head, nil
}

// retainedTopicCountLocked counts messages still retained for a topic. Topic
// messages have no stream offset, so this must not apply the Offset > after filter
// that stream lag depends on.
func (s *MemoryStore) retainedTopicCountLocked(ctx context.Context, ids []string) int {
	count := 0
	for _, id := range ids {
		if m := s.messages[id]; m != nil && tenantAllowed(ctx, m.TenantID) {
			count++
		}
	}
	return count
}

func (s *MemoryStore) visibleMessageCountLocked(ctx context.Context, ids []string, after uint64, tenant string) int {
	count := 0
	for _, id := range ids {
		m := s.messages[id]
		if m != nil && m.Offset > after && tenantAllowed(ctx, m.TenantID) && (tenant == "" || m.TenantID == tenant) {
			count++
		}
	}
	return count
}

func (s *MemoryStore) listIDsLocked(ids []string, limit int, dlqOnly bool) []Message {
	if limit <= 0 || limit > len(ids) {
		limit = len(ids)
	}
	out := make([]Message, 0, limit)
	for _, id := range ids {
		if len(out) >= limit {
			break
		}
		if m := s.peekMsg(id); m != nil {
			if isTerminalQueueStatus(m.Status) {
				continue
			}
			if dlqOnly && m.Status != MessageDeadLettered {
				continue
			}
			out = append(out, cloneMessage(*m))
		}
	}
	return out
}

func (s *MemoryStore) resolveMoveIDsLocked(req MoveRequest) []string {
	if len(req.MessageIDs) > 0 {
		ids := make([]string, 0, len(req.MessageIDs))
		seen := make(map[string]struct{}, len(req.MessageIDs))
		for _, id := range req.MessageIDs {
			if id == "" {
				continue
			}
			if _, exists := seen[id]; exists {
				continue
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
		return ids
	}
	switch req.SourceType {
	case DestinationQueue, DestinationDLQ:
		if q := s.queues[req.Source]; q != nil {
			return append([]string(nil), q.ids[q.head:]...)
		}
	case DestinationTopic:
		if t := s.topics[req.Source]; t != nil {
			return append([]string(nil), t.ids...)
		}
	case DestinationStream, DestinationArchive:
		if st := s.streams[req.Source]; st != nil {
			return append([]string(nil), st.ids...)
		}
	}
	return nil
}

func (s *MemoryStore) moveSourceMatchesLocked(req MoveRequest, message *Message) bool {
	if message == nil || req.Source == "" {
		return false
	}
	switch req.SourceType {
	case DestinationQueue, DestinationDLQ:
		return message.Queue == req.Source && !isTerminalQueueStatus(message.Status)
	case DestinationTopic:
		if topic := s.topics[req.Source]; topic == nil {
			return false
		}
		return message.Topic == req.Source
	case DestinationStream, DestinationArchive:
		if stream := s.streams[req.Source]; stream == nil {
			return false
		}
		return message.Stream == req.Source
	default:
		return false
	}
}

func moveIsSelfTransfer(req MoveRequest) bool {
	if req.Mode == MoveCopy || req.Mode == MoveReplay || req.Source == "" || req.Source != req.Destination {
		return false
	}
	sourceQueue := req.SourceType == DestinationQueue || req.SourceType == DestinationDLQ
	destinationQueue := req.DestinationType == DestinationQueue || req.DestinationType == DestinationDLQ
	if sourceQueue && destinationQueue {
		return true
	}
	if req.SourceType == DestinationTopic && req.DestinationType == DestinationTopic {
		return true
	}
	sourceStream := req.SourceType == DestinationStream || req.SourceType == DestinationArchive
	destinationStream := req.DestinationType == DestinationStream || req.DestinationType == DestinationArchive
	return sourceStream && destinationStream
}

func (s *MemoryStore) removeFromSourceLocked(kind DestinationKind, source, id string) {
	switch kind {
	case DestinationQueue, DestinationDLQ:
		s.removeFromQueueLocked(source, id)
	case DestinationTopic:
		if t := s.topics[source]; t != nil {
			t.ids = removeID(t.ids, id)
		}
	case DestinationStream, DestinationArchive:
		if st := s.streams[source]; st != nil {
			st.ids = removeID(st.ids, id)
		}
	}
}

func (s *MemoryStore) removeFromQueueLocked(queue, id string) {
	if q := s.queues[queue]; q != nil {
		if q.depth > 0 {
			q.depth--
		}
		s.advanceQueueHeadLocked(q)
	}
}

func (s *MemoryStore) advanceQueueHeadLocked(q *memoryQueue) {
	for q.head < len(q.ids) {
		if v := s.scanViewLocked(q.ids[q.head]); v.exists && v.queue == q.cfg.Name && !isTerminalQueueStatus(v.status) {
			break
		}
		q.head++
	}
	if q.head > 4096 && q.head*2 >= len(q.ids) {
		copy(q.ids, q.ids[q.head:])
		q.ids = q.ids[:len(q.ids)-q.head]
		q.head = 0
	}
}

func (s *MemoryStore) listQueueIDsLocked(q *memoryQueue, queue string, limit int) []Message {
	if limit <= 0 || limit > q.depth {
		limit = q.depth
	}
	out := make([]Message, 0, limit)
	for _, id := range q.ids[q.head:] {
		if len(out) >= limit {
			break
		}
		m := s.peekMsg(id)
		if m == nil || m.Queue != queue || isTerminalQueueStatus(m.Status) {
			continue
		}
		out = append(out, cloneMessage(*m))
	}
	return out
}

func removeID(ids []string, id string) []string {
	for i, v := range ids {
		if v == id {
			copy(ids[i:], ids[i+1:])
			return ids[:len(ids)-1]
		}
	}
	return ids
}

func (s *MemoryStore) addHistoryLocked(id string, status MessageStatus, event, source, target, reason, actor, errText string) {
	if s.historyLimit <= 0 {
		return
	}
	history := append(s.history[id], MessageHistory{MessageID: id, Status: status, Event: event, Source: source, Target: target, Reason: reason, Actor: actor, Error: errText, Time: time.Now()})
	if len(history) > s.historyLimit {
		copy(history, history[len(history)-s.historyLimit:])
		history = history[:s.historyLimit]
	}
	s.history[id] = history
}

func cloneMessage(in Message) Message {
	if len(in.Headers) > 0 {
		in.Headers = cloneMap(in.Headers)
	}
	if len(in.Metadata) > 0 {
		in.Metadata = cloneMap(in.Metadata)
	}
	if len(in.Payload) > 0 {
		in.Payload = append([]byte(nil), in.Payload...)
	}
	return in
}

// sharedMessage returns a view of in that aliases in's payload, headers and
// metadata instead of copying them.
//
// It exists because deep-copying Headers and Metadata dominated allocation on the
// consume path: cloning two map[string]string values costs three allocations
// each, and cloneMap accounted for over half of all allocations while leasing and
// acknowledging. A Message handed to a caller by Lease or returned by Append is
// already an immutable snapshot as far as the broker is concerned, because
// nothing in the store rewrites a stored message's payload or maps after insert:
// the fields that do change (Status, Attempts, LeaseToken, ConsumerID,
// LastError, Redeliveries) are scalars or time values held in the struct, and
// Update stores its own deep copy.
//
// The contract is therefore: treat Payload, Headers and Metadata on a returned
// message as read-only. Assigning a new map or slice to those fields on a copy is
// fine; writing through the existing map or slice corrupts the stored message and
// any other holder of it. Get, ReadStream, ListQueue and History still return
// deep copies, so callers who want to mutate have an API that hands them
// ownership.
func sharedMessage(in Message) Message { return in }

func filterMessage(m Message, f MessageFilter) bool {
	if f.Status != "" && m.Status != f.Status {
		return false
	}
	if f.Type != "" && m.Type != f.Type {
		return false
	}
	if f.TenantID != "" && m.TenantID != f.TenantID {
		return false
	}
	for k, v := range f.Headers {
		if m.Headers[k] != v {
			return false
		}
	}
	return true
}

func dedupWindow(msg Message) time.Duration {
	if msg.Metadata != nil {
		if raw := msg.Metadata["_dedup_window_ns"]; raw != "" {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
				return time.Duration(n)
			}
		}
	}
	return 10 * time.Minute
}

func firstNonEmpty(a, b string) string {
	if a != "" {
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
func itoa(i int) string { return strconvFormatInt(int64(i)) }
func newIDLocked(s *MemoryStore, prefix string) string {
	return prefix + "-" + strconvFormatInt(time.Now().UnixNano()) + "-" + strconvFormatInt(int64(s.rand.Int31()))
}
func newIDFromTime() string { return strconvFormatInt(time.Now().UnixNano()) }

func strconvFormatInt(i int64) string { return strconv.FormatInt(i, 36) }

// FileWALStore is a durable local store that appends every mutation to JSONL and
// rebuilds the in-memory indexes on startup. It is intended for embedded and
// single-node standalone deployments. Encryption is optional — set EncryptionKey
// in the config to enable AES-GCM encryption of all WAL records at rest.
type FileWALStore struct {
	*MemoryStore
	path        string
	file        *os.File
	gcm         cipher.AEAD
	keyName     string
	gc          *groupCommitWriter
	writeMu     sync.Mutex
	appendBatch *opBatcher
	leaseBatch  *opBatcher
	ackBatch    *opBatcher
}

func (*FileWALStore) ConfirmationLevel() ConfirmLevel { return ConfirmPersisted }

func (s *FileWALStore) StoreHealth() error {
	if s == nil || s.gc == nil {
		return ErrClosed
	}
	return s.gc.healthError()
}

func (s *FileWALStore) Stats(ctx context.Context) (StoreStats, error) {
	stats, err := s.MemoryStore.Stats(ctx)
	if err == nil && s.gc != nil {
		stats.WALGroupCommit = s.gc.stats()
	}
	return stats, err
}

// FileWALStoreConfig configures the FileWALStore.
type FileWALStoreConfig struct {
	Dir           string
	EncryptionKey []byte
	KeyName       string
}

type walRecord struct {
	Op                string                  `json:"op"`
	Message           Message                 `json:"message,omitempty"`
	Dests             []Destination           `json:"dests,omitempty"`
	Entries           []AppendEntry           `json:"entries,omitempty"`
	Queue             QueueConfig             `json:"queue,omitempty"`
	Topic             TopicConfig             `json:"topic,omitempty"`
	Stream            StreamConfig            `json:"stream,omitempty"`
	Lease             LeaseRequest            `json:"lease,omitempty"`
	Messages          []Message               `json:"messages,omitempty"`
	Ack               AckRequest              `json:"ack,omitempty"`
	Acks              []AckRequest            `json:"acks,omitempty"`
	Nack              NackRequest             `json:"nack,omitempty"`
	Move              MoveRequest             `json:"move,omitempty"`
	QueueName         string                  `json:"queue_name,omitempty"`
	Offset            OffsetCommit            `json:"offset,omitempty"`
	OffsetTransaction OffsetAppendTransaction `json:"offset_transaction,omitempty"`
	ExpectedOffset    uint64                  `json:"expected_offset,omitempty"`
	At                time.Time               `json:"at"`
	Checksum          string                  `json:"checksum,omitempty"`
}

func NewFileWALStore(dir string) (*FileWALStore, error) {
	return NewFileWALStoreWithConfig(FileWALStoreConfig{Dir: dir})
}

// NewFileWALStoreWithConfig creates a FileWALStore with optional encryption.
// If EncryptionKey is nil or empty, WAL records are stored in plaintext.
// If EncryptionKey is provided (16, 24, or 32 bytes), all records are AES-GCM encrypted.
func NewFileWALStoreWithConfig(cfg FileWALStoreConfig) (*FileWALStore, error) {
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(cfg.Dir, "broker.wal.jsonl")
	st := &FileWALStore{MemoryStore: NewMemoryStore(), path: path, keyName: cfg.KeyName}
	// Set up optional encryption
	if len(cfg.EncryptionKey) > 0 {
		block, err := aes.NewCipher(cfg.EncryptionKey)
		if err != nil {
			return nil, fmt.Errorf("wal: invalid encryption key: %w", err)
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("wal: init GCM: %w", err)
		}
		st.gcm = gcm
	}
	if err := st.recover(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	st.file = f
	st.gc = newGroupCommitWriter(f)
	st.appendBatch = newOpBatcher(st.processAppendBatch)
	st.leaseBatch = newOpBatcher(st.processLeaseBatch)
	st.ackBatch = newOpBatcher(st.processAckBatch)
	return st, nil
}

func (s *FileWALStore) recover() error {
	f, err := os.Open(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var offset int64
	var recoveryErrors []error
	for {
		line, readErr := r.ReadBytes('\n')
		if len(line) == 0 && errors.Is(readErr, io.EOF) {
			s.normalizeRecoveredInflight()
			if len(recoveryErrors) > 0 {
				return fmt.Errorf("WAL recovery completed with %d errors: %w", len(recoveryErrors), errors.Join(recoveryErrors...))
			}
			return nil
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			// Handle encrypted records
			data := trimmed
			if bytes.HasPrefix(data, []byte("ENC:")) {
				if s.gcm == nil {
					recoveryErrors = append(recoveryErrors, fmt.Errorf("encrypted WAL record at offset %d but no encryption key configured", offset))
					offset += int64(len(line))
					continue
				}
				encoded := data[4:] // strip "ENC:" prefix
				encrypted, err := base64.StdEncoding.DecodeString(string(encoded))
				if err != nil {
					recoveryErrors = append(recoveryErrors, fmt.Errorf("base64 decode WAL record at offset %d: %w", offset, err))
					offset += int64(len(line))
					continue
				}
				if len(encrypted) < s.gcm.NonceSize() {
					recoveryErrors = append(recoveryErrors, fmt.Errorf("encrypted WAL record too short at offset %d", offset))
					offset += int64(len(line))
					continue
				}
				nonce := encrypted[:s.gcm.NonceSize()]
				ciphertext := encrypted[s.gcm.NonceSize():]
				plaintext, err := s.gcm.Open(nil, nonce, ciphertext, nil)
				if err != nil {
					recoveryErrors = append(recoveryErrors, fmt.Errorf("decrypt WAL record at offset %d: %w", offset, err))
					offset += int64(len(line))
					continue
				}
				data = plaintext
			}
			var rec walRecord
			if err := json.Unmarshal(data, &rec); err != nil {
				if errors.Is(readErr, io.EOF) {
					_ = os.Truncate(s.path, offset)
					s.normalizeRecoveredInflight()
					return nil
				}
				// Skip corrupted record but continue recovery.
				recoveryErrors = append(recoveryErrors, fmt.Errorf("corrupted WAL record at offset %d: %w", offset, err))
				offset += int64(len(line))
				continue
			}
			if err := verifyWALRecord(rec); err != nil {
				if errors.Is(readErr, io.EOF) {
					_ = os.Truncate(s.path, offset)
					s.normalizeRecoveredInflight()
					return nil
				}
				// Skip invalid record but continue recovery.
				recoveryErrors = append(recoveryErrors, fmt.Errorf("invalid WAL record at offset %d: %w", offset, err))
				offset += int64(len(line))
				continue
			}
			if err := s.applyRecovered(rec); err != nil {
				// Log but continue recovery; non-fatal errors (e.g., queue not found) are expected.
				recoveryErrors = append(recoveryErrors, fmt.Errorf("replay %s at offset %d: %w", rec.Op, offset, err))
			}
		}
		offset += int64(len(line))
		if errors.Is(readErr, io.EOF) {
			s.normalizeRecoveredInflight()
			if len(recoveryErrors) > 0 {
				return fmt.Errorf("WAL recovery completed with %d errors: %w", len(recoveryErrors), errors.Join(recoveryErrors...))
			}
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func (s *FileWALStore) normalizeRecoveredInflight() {
	s.MemoryStore.mu.Lock()
	defer s.MemoryStore.mu.Unlock()
	for _, m := range s.MemoryStore.messages {
		switch m.Status {
		case MessageLeased, MessageDelivered, MessageProcessing, MessageProgressing:
			m.Status = MessageQueued
			m.LeaseToken = ""
			m.LeaseUntil = time.Time{}
			m.Redeliveries++
			s.MemoryStore.addHistoryLocked(m.ID, MessageQueued, "recovered_redelivery", m.Queue, "", "broker restart", m.ConsumerID, "")
		}
	}
}

// benignReplayError reports whether a replay failure is expected after the
// target has already disappeared (acked, purged, or renamed since the record
// was written). These must not fail recovery: the WAL is a log of intent, and a
// record whose subject is gone is a no-op rather than corruption.
func benignReplayError(err error) bool {
	return errors.Is(err, ErrMessageNotFound) ||
		errors.Is(err, ErrQueueNotFound) ||
		errors.Is(err, ErrStreamNotFound) ||
		errors.Is(err, ErrTopicNotFound) ||
		errors.Is(err, ErrClosed)
}

func (s *FileWALStore) applyRecovered(r walRecord) error {
	ctx := context.Background()
	var err error
	switch r.Op {
	case "declare_queue":
		err = s.MemoryStore.DeclareQueue(ctx, r.Queue)
	case "declare_topic":
		err = s.MemoryStore.DeclareTopic(ctx, r.Topic)
	case "declare_stream":
		err = s.MemoryStore.DeclareStream(ctx, r.Stream)
	case "append":
		_, err = s.MemoryStore.Append(ctx, r.Message, r.Dests)
	case "append_atomic":
		err = s.MemoryStore.appendRecoveredAtomic(r.Entries)
	case "stream_transaction":
		return s.MemoryStore.applyStreamTransaction(r)
	case "lease":
		err = s.MemoryStore.Update(ctx, r.Message)
	case "lease_batch", "update_batch":
		err = errors.Join(s.MemoryStore.UpdateBatch(ctx, r.Messages)...)
	case "ack":
		err = s.MemoryStore.Ack(ctx, r.Ack)
	case "ack_batch":
		err = errors.Join(s.MemoryStore.AckBatch(ctx, r.Acks)...)
	case "nack":
		err = s.MemoryStore.Nack(ctx, r.Nack)
	case "move":
		_, err = s.MemoryStore.Move(ctx, r.Move)
	case "pause_queue":
		err = s.MemoryStore.PauseQueue(ctx, r.QueueName)
	case "resume_queue":
		err = s.MemoryStore.ResumeQueue(ctx, r.QueueName)
	case "purge_queue":
		_, err = s.MemoryStore.PurgeQueue(ctx, r.QueueName)
	case "update":
		err = s.MemoryStore.Update(ctx, r.Message)
	case "commit_offset":
		err = s.MemoryStore.CommitOffset(ctx, legacyOffsetCommit(r.Offset))
	case "commit_offset_tenant":
		err = s.MemoryStore.CommitOffset(ctx, r.Offset)
	case "commit_offset_append":
		err = s.MemoryStore.appendRecoveredOffsetAtomic(r.Entries, r.Offset, r.OffsetTransaction)
	case "commit_offset_append_txn":
		err = s.MemoryStore.appendRecoveredOffsetAtomic(r.Entries, r.Offset, r.OffsetTransaction)
	case "sweep_leases":
		s.MemoryStore.applySweepLeases(r.Messages)
		return nil
	}
	if err != nil && benignReplayError(err) {
		return nil
	}
	return err
}

func (s *FileWALStore) write(r walRecord) error {
	req, err := s.writeAsync(r)
	if err != nil {
		return err
	}
	return s.gc.await(req)
}

// writeAsync queues the record in WAL order and returns before the fsync. The
// caller must hold writeMu while calling it and call s.gc.await(req) after
// releasing the lock.
func (s *FileWALStore) writeAsync(r walRecord) (*groupCommitReq, error) {
	if s.file == nil {
		return nil, ErrClosed
	}
	r.At = time.Now()
	r.Checksum = ""
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	r.Checksum = hex.EncodeToString(sum[:])
	line, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	// Optional AES-GCM encryption at rest
	if s.gcm != nil {
		nonce := make([]byte, s.gcm.NonceSize())
		if _, err := io.ReadFull(cryptorand.Reader, nonce); err != nil {
			return nil, fmt.Errorf("wal: generate nonce: %w", err)
		}
		encrypted := s.gcm.Seal(nonce, nonce, line, nil)
		// Base64-encode to avoid newlines in binary data breaking line-based reading
		encoded := make([]byte, base64.StdEncoding.EncodedLen(len(encrypted)))
		base64.StdEncoding.Encode(encoded, encrypted)
		line = append([]byte("ENC:"), encoded...)
	}
	line = append(line, '\n')
	return s.gc.enqueue(line, false)
}

func verifyWALRecord(r walRecord) error {
	if r.Checksum == "" {
		// Legacy WAL records from older versions are accepted so existing data can
		// be upgraded in place. New writes always include a checksum.
		return nil
	}
	want := r.Checksum
	r.Checksum = ""
	payload, err := json.Marshal(r)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(payload)
	got := hex.EncodeToString(sum[:])
	if !constantTimeEqual(got, want) {
		return errf(ErrInvalidMessage, "wal checksum mismatch")
	}
	return nil
}

func (s *FileWALStore) DeclareQueue(ctx context.Context, cfg QueueConfig) error {
	if err := validateSharedDeclaration(ctx, cfg.Name, "queue"); err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.write(walRecord{Op: "declare_queue", Queue: cfg}); err != nil {
		return err
	}
	return s.MemoryStore.DeclareQueue(ctx, cfg)
}
func (s *FileWALStore) DeclareTopic(ctx context.Context, cfg TopicConfig) error {
	if err := validateSharedDeclaration(ctx, cfg.Name, "topic"); err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.write(walRecord{Op: "declare_topic", Topic: cfg}); err != nil {
		return err
	}
	return s.MemoryStore.DeclareTopic(ctx, cfg)
}
func (s *FileWALStore) DeclareStream(ctx context.Context, cfg StreamConfig) error {
	if err := validateSharedDeclaration(ctx, cfg.Name, "stream"); err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.write(walRecord{Op: "declare_stream", Stream: cfg}); err != nil {
		return err
	}
	return s.MemoryStore.DeclareStream(ctx, cfg)
}

func validateSharedDeclaration(ctx context.Context, name, kind string) error {
	if hasRestrictedTenantScope(ctx) {
		return errf(ErrUnauthorized, "tenant-scoped credentials cannot alter shared %s configuration", kind)
	}
	if name == "" {
		return errf(ErrInvalidMessage, "%s name required", kind)
	}
	return nil
}
func (s *FileWALStore) Append(ctx context.Context, msg Message, dests []Destination) ([]Message, error) {
	return s.durableAppend(ctx, []AppendEntry{{Message: msg, Destinations: dests}})
}
func (s *FileWALStore) AppendAtomic(ctx context.Context, entries []AppendEntry) ([]Message, error) {
	return s.durableAppend(ctx, entries)
}
func (s *FileWALStore) AppendAtomicMinimal(ctx context.Context, entries []AppendEntry) error {
	_, err := s.durableAppend(ctx, entries)
	return err
}
func (s *FileWALStore) AppendAtomicOwned(ctx context.Context, entries []AppendEntry) error {
	_, err := s.durableAppend(ctx, entries)
	return err
}
func (s *FileWALStore) durableAppend(ctx context.Context, entries []AppendEntry) ([]Message, error) {
	if s.appendBatch != nil {
		return s.appendBatch.submit(ctx, entries)
	}
	s.writeMu.Lock()
	out, err := s.MemoryStore.prepareAppendAtomic(ctx, entries)
	if err != nil {
		s.writeMu.Unlock()
		return nil, err
	}
	persisted := storedAppendEntries(out)
	req, err := s.writeAsync(walRecord{Op: "append_atomic", Entries: persisted})
	if err != nil {
		s.writeMu.Unlock()
		return nil, err
	}
	// Apply immediately, hidden from readers, so the next append validates
	// against it; the fsync wait happens outside writeMu so concurrent appends
	// share one commit.
	applyErr := s.MemoryStore.appendRecoveredAtomicPending(persisted)
	s.writeMu.Unlock()
	if err := s.gc.await(req); err != nil {
		return nil, err
	}
	s.MemoryStore.commitPending(persisted)
	if applyErr != nil {
		return nil, fmt.Errorf("apply durable append: %w", applyErr)
	}
	return out, nil
}

func (s *FileWALStore) Lease(ctx context.Context, req LeaseRequest) ([]Message, error) {
	if s.leaseBatch != nil {
		return s.leaseBatch.submit(ctx, req)
	}
	s.writeMu.Lock()
	msgs, err := s.MemoryStore.prepareLease(ctx, req)
	if err != nil || len(msgs) == 0 {
		s.writeMu.Unlock()
		return msgs, err
	}
	pending, err := s.writeAsync(walRecord{Op: "lease_batch", Messages: msgs, Lease: req})
	if err != nil {
		s.writeMu.Unlock()
		return nil, err
	}
	applyErr := s.MemoryStore.applyLease(ctx, msgs, req)
	s.writeMu.Unlock()
	if err := s.gc.await(pending); err != nil {
		return nil, err
	}
	if applyErr != nil {
		return nil, applyErr
	}
	return msgs, nil
}
func (s *FileWALStore) Ack(ctx context.Context, req AckRequest) error {
	if s.ackBatch != nil {
		_, err := s.ackBatch.submit(ctx, req)
		return err
	}
	s.writeMu.Lock()
	if err := s.MemoryStore.validateAckLease(ctx, req); err != nil {
		s.writeMu.Unlock()
		return err
	}
	pending, err := s.writeAsync(walRecord{Op: "ack", Ack: req})
	if err != nil {
		s.writeMu.Unlock()
		return err
	}
	applyErr := s.MemoryStore.Ack(ctx, req)
	s.writeMu.Unlock()
	if err := s.gc.await(pending); err != nil {
		return err
	}
	return applyErr
}
func (s *FileWALStore) AckBatch(ctx context.Context, reqs []AckRequest) []error {
	s.writeMu.Lock()
	errs := make([]error, len(reqs))
	valid := make([]int, 0, len(reqs))
	validReqs := make([]AckRequest, 0, len(reqs))
	for i, req := range reqs {
		if err := s.MemoryStore.validateAckLease(ctx, req); err != nil {
			errs[i] = err
		} else {
			valid = append(valid, i)
			validReqs = append(validReqs, req)
		}
	}
	if len(valid) == 0 {
		s.writeMu.Unlock()
		return errs
	}
	pending, walErr := s.writeAsync(walRecord{Op: "ack_batch", Acks: validReqs})
	if walErr != nil {
		s.writeMu.Unlock()
		for _, i := range valid {
			errs[i] = walErr
		}
		return errs
	}
	applyErrs := s.MemoryStore.AckBatch(ctx, validReqs)
	s.writeMu.Unlock()
	if walErr := s.gc.await(pending); walErr != nil {
		for _, i := range valid {
			errs[i] = walErr
		}
		return errs
	}
	for j, i := range valid {
		errs[i] = applyErrs[j]
	}
	return errs
}
func (s *FileWALStore) Nack(ctx context.Context, req NackRequest) error {
	s.writeMu.Lock()
	if err := s.MemoryStore.validateNackLease(ctx, req); err != nil {
		s.writeMu.Unlock()
		return err
	}
	pending, err := s.writeAsync(walRecord{Op: "nack", Nack: req})
	if err != nil {
		s.writeMu.Unlock()
		return err
	}
	applyErr := s.MemoryStore.Nack(ctx, req)
	s.writeMu.Unlock()
	if err := s.gc.await(pending); err != nil {
		return err
	}
	return applyErr
}
func (s *FileWALStore) ExtendLease(ctx context.Context, req LeaseRequest) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	m, err := s.MemoryStore.validateExtendLease(ctx, req)
	if err != nil {
		return err
	}
	if req.VisibilityTimeout <= 0 {
		req.VisibilityTimeout = 30 * time.Second
	}
	m.LeaseUntil = time.Now().Add(req.VisibilityTimeout)
	if err := s.write(walRecord{Op: "lease", Message: m, Lease: req}); err != nil {
		return err
	}
	return s.MemoryStore.ExtendLease(ctx, req)
}
func (s *FileWALStore) Update(ctx context.Context, msg Message) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, ok, err := s.MemoryStore.Get(ctx, msg.ID); err != nil || !ok {
		if err != nil {
			return err
		}
		return ErrMessageNotFound
	}
	if err := s.write(walRecord{Op: "update", Message: msg}); err != nil {
		return err
	}
	return s.MemoryStore.Update(ctx, msg)
}
func (s *FileWALStore) UpdateBatch(ctx context.Context, messages []Message) []error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	errs := make([]error, len(messages))
	successful := make([]Message, 0, len(messages))
	indices := make([]int, 0, len(messages))
	for i, msg := range messages {
		_, ok, err := s.MemoryStore.Get(ctx, msg.ID)
		if err != nil {
			errs[i] = err
		} else if !ok {
			errs[i] = ErrMessageNotFound
		} else {
			successful = append(successful, messages[i])
			indices = append(indices, i)
		}
	}
	if len(successful) == 0 {
		return errs
	}
	if err := s.write(walRecord{Op: "update_batch", Messages: successful}); err != nil {
		for _, i := range indices {
			errs[i] = err
		}
		return errs
	}
	applied := s.MemoryStore.UpdateBatch(ctx, successful)
	for i, index := range indices {
		errs[index] = applied[i]
	}
	return errs
}
func (s *FileWALStore) Move(ctx context.Context, req MoveRequest) (MoveResult, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.write(walRecord{Op: "move", Move: req}); err != nil {
		return MoveResult{}, err
	}
	return s.MemoryStore.Move(ctx, req)
}

// requireQueue validates a control-plane target before its WAL record is
// appended. Writing the record first would leave a mutation that cannot be
// applied on replay, and FileWALStore recovery treats apply errors as fatal.
func (s *FileWALStore) requireQueue(name string) error {
	if !s.MemoryStore.queueExists(name) {
		return ErrQueueNotFound
	}
	return nil
}

func (s *FileWALStore) PauseQueue(ctx context.Context, name string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.requireQueue(name); err != nil {
		return err
	}
	if err := s.write(walRecord{Op: "pause_queue", QueueName: name}); err != nil {
		return err
	}
	return s.MemoryStore.PauseQueue(ctx, name)
}
func (s *FileWALStore) ResumeQueue(ctx context.Context, name string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.requireQueue(name); err != nil {
		return err
	}
	if err := s.write(walRecord{Op: "resume_queue", QueueName: name}); err != nil {
		return err
	}
	return s.MemoryStore.ResumeQueue(ctx, name)
}
func (s *FileWALStore) PurgeQueue(ctx context.Context, name string) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.requireQueue(name); err != nil {
		return 0, err
	}
	if err := s.write(walRecord{Op: "purge_queue", QueueName: name}); err != nil {
		return 0, err
	}
	return s.MemoryStore.PurgeQueue(ctx, name)
}
func (s *FileWALStore) CommitOffset(ctx context.Context, commit OffsetCommit) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	persisted, err := durableOffsetCommit(ctx, commit)
	if err != nil {
		return err
	}
	if err := s.write(walRecord{Op: "commit_offset_tenant", Offset: persisted}); err != nil {
		return err
	}
	return s.MemoryStore.CommitOffset(context.Background(), persisted)
}

func (s *FileWALStore) CommitOffsetAndAppend(ctx context.Context, commit OffsetCommit, entries []AppendEntry) ([]Message, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	commit, entries, fingerprint, err := prepareOffsetAppendRequest(ctx, commit, entries)
	if err != nil {
		return nil, err
	}
	if _, err := s.MemoryStore.ConsumerOffset(ctx, commit); err != nil {
		return nil, err
	}
	if transaction, found, err := s.MemoryStore.lookupOffsetAppendTransaction(commit, fingerprint); err != nil {
		return nil, err
	} else if found {
		return transaction.Messages, nil
	}
	persistedOffset, err := durableOffsetCommit(ctx, commit)
	if err != nil {
		return nil, err
	}
	prepared, err := s.MemoryStore.prepareAppendAtomic(ctx, entries)
	if err != nil {
		return nil, err
	}
	persistedEntries := storedAppendEntries(prepared)
	transaction := OffsetAppendTransaction{}
	if fingerprint != "" {
		transaction = OffsetAppendTransaction{Fingerprint: fingerprint, Messages: compactOffsetAppendMessages(prepared), CreatedAt: time.Now()}
	}
	op := "commit_offset_append"
	if fingerprint != "" {
		op = "commit_offset_append_txn"
	}
	if err := s.write(walRecord{Op: op, Offset: persistedOffset, Entries: persistedEntries, OffsetTransaction: transaction}); err != nil {
		return nil, err
	}
	if err := s.MemoryStore.appendRecoveredOffsetAtomic(persistedEntries, persistedOffset, transaction); err != nil {
		return nil, fmt.Errorf("apply durable offset and append: %w", err)
	}
	return prepared, nil
}

// SweepLeases implements WAL-first ordering: compute the deterministic
// expiry set without mutating, persist it, then apply it. Without this override
// the promoted MemoryStore.SweepLeases would mutate memory only and every
// un-lease would be lost on crash.
func (s *FileWALStore) SweepLeases(ctx context.Context, now time.Time) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	expired, err := s.MemoryStore.prepareSweepLeases(ctx, now)
	if err != nil || len(expired) == 0 {
		return 0, err
	}
	if err := s.write(walRecord{Op: "sweep_leases", Messages: expired}); err != nil {
		return 0, err
	}
	return s.MemoryStore.applySweepLeases(expired), nil
}

type appendPrep struct {
	req       *opBatchRequest
	out       []Message
	persisted []AppendEntry
}

func (s *FileWALStore) processAppendBatch(batch []*opBatchRequest) {
	s.writeMu.Lock()
	preps := make([]appendPrep, 0, len(batch))
	pendings := make([]*groupCommitReq, 0, len(batch))
	for _, r := range batch {
		entries, ok := r.payload.([]AppendEntry)
		if !ok {
			r.result <- opBatchResult{err: errors.New("invalid append payload")}
			continue
		}
		out, err := s.MemoryStore.prepareAppendAtomic(r.ctx, entries)
		if err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		persisted := storedAppendEntries(out)
		wreq, err := s.writeAsync(walRecord{Op: "append_atomic", Entries: persisted})
		if err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		applyErr := s.MemoryStore.appendRecoveredAtomicPending(persisted)
		preps = append(preps, appendPrep{req: r, out: out, persisted: persisted})
		pendings = append(pendings, wreq)
		_ = applyErr
	}
	s.writeMu.Unlock()
	for i, p := range preps {
		if err := s.gc.await(pendings[i]); err != nil {
			p.req.result <- opBatchResult{err: err}
			continue
		}
		s.MemoryStore.commitPending(p.persisted)
		p.req.result <- opBatchResult{messages: p.out}
	}
}

type leasePrep struct {
	req  *opBatchRequest
	msgs []Message
	lreq LeaseRequest
}

func (s *FileWALStore) processLeaseBatch(batch []*opBatchRequest) {
	s.writeMu.Lock()
	preps := make([]leasePrep, 0, len(batch))
	pendings := make([]*groupCommitReq, 0, len(batch))
	for _, r := range batch {
		lreq, ok := r.payload.(LeaseRequest)
		if !ok {
			r.result <- opBatchResult{err: errors.New("invalid lease payload")}
			continue
		}
		msgs, err := s.MemoryStore.prepareLease(r.ctx, lreq)
		if err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		if len(msgs) == 0 {
			r.result <- opBatchResult{messages: msgs}
			continue
		}
		wreq, err := s.writeAsync(walRecord{Op: "lease_batch", Messages: msgs, Lease: lreq})
		if err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		applyErr := s.MemoryStore.applyLease(r.ctx, msgs, lreq)
		preps = append(preps, leasePrep{req: r, msgs: msgs, lreq: lreq})
		pendings = append(pendings, wreq)
		_ = applyErr
	}
	s.writeMu.Unlock()
	for i, p := range preps {
		if err := s.gc.await(pendings[i]); err != nil {
			p.req.result <- opBatchResult{err: err}
			continue
		}
		p.req.result <- opBatchResult{messages: p.msgs}
	}
}

type ackPrep struct {
	req *opBatchRequest
	ack AckRequest
}

func (s *FileWALStore) processAckBatch(batch []*opBatchRequest) {
	s.writeMu.Lock()
	preps := make([]ackPrep, 0, len(batch))
	pendings := make([]*groupCommitReq, 0, len(batch))
	for _, r := range batch {
		areq, ok := r.payload.(AckRequest)
		if !ok {
			r.result <- opBatchResult{err: errors.New("invalid ack payload")}
			continue
		}
		if err := s.MemoryStore.validateAckLease(r.ctx, areq); err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		wreq, err := s.writeAsync(walRecord{Op: "ack", Ack: areq})
		if err != nil {
			r.result <- opBatchResult{err: err}
			continue
		}
		applyErr := s.MemoryStore.Ack(r.ctx, areq)
		preps = append(preps, ackPrep{req: r, ack: areq})
		pendings = append(pendings, wreq)
		_ = applyErr
	}
	s.writeMu.Unlock()
	for i, p := range preps {
		if err := s.gc.await(pendings[i]); err != nil {
			p.req.result <- opBatchResult{err: err}
			continue
		}
		p.req.result <- opBatchResult{}
	}
}

func (s *FileWALStore) Close() error {
	if s.appendBatch != nil {
		s.appendBatch.close()
	}
	if s.leaseBatch != nil {
		s.leaseBatch.close()
	}
	if s.ackBatch != nil {
		s.ackBatch.close()
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var joined error
	if s.gc != nil {
		joined = errors.Join(joined, s.gc.close())
	}
	joined = errors.Join(joined, s.MemoryStore.Close())
	if s.file != nil {
		joined = errors.Join(joined, s.file.Close())
	}
	return joined
}
