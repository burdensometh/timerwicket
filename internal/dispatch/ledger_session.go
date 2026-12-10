package dispatch

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

// Bounds for retained ledger observations. Retention is finite on both the
// number of concurrent views (LRU eviction) and their age (TTL). The stored
// rows are value copies of the account at opening time, so retention never
// aliases live jobs and the scheduler never waits on page reads.
const (
	DefaultLedgerMaxViews = 32
	DefaultLedgerTTL      = 15 * time.Minute
	LedgerDefaultLimit    = 32
	LedgerPageMaxLimit    = 128
	// LedgerMaxEntriesPerView is the structural ceiling: a ledger observation
	// only contains non-terminal jobs and admission caps active jobs at 8192.
	LedgerMaxEntriesPerView = 8192
)

// Stable rejection codes. They are returned as the socket error code so a
// reviewer client can distinguish "start a new view" from a bad request.
const (
	CodeLedgerFilterMismatch     = "ledger_filter_mismatch"
	CodeLedgerObservationExpired = "ledger_observation_expired"
	CodeLedgerCursorInvalid      = "ledger_cursor_invalid"
)

// LedgerSession is an immutable point-in-time ledger account.
type LedgerSession struct {
	ID         string
	Seq        uint64
	Created    timing.Reading
	Generation uint64
	Selection  LedgerSelection
	Entries    []LedgerEntry
	ExpiresAt  timing.Tick
	lastUsed   timing.Tick
}

func (v *LedgerSession) info(retained, maxViews int, ttl time.Duration, pageSize int) LedgerSessionInfo {
	return LedgerSessionInfo{
		ID: v.ID, SessionID: v.ID, Created: v.Created,
		PolicyGeneration: v.Generation, Filter: v.Selection,
		Total: len(v.Entries), PageSize: pageSize, ExpiresAt: v.ExpiresAt,
		RetainedViews: retained, MaxViews: maxViews, TTLMS: ttl.Milliseconds(),
	}
}

// LedgerRetentionStats describes the finite retention budget.
type LedgerRetentionStats struct {
	Views      int   `json:"views"`
	MaxViews   int   `json:"max_views"`
	Entries    int   `json:"entries"`
	MaxEntries int   `json:"max_entries"`
	TTLMS      int64 `json:"ttl_ms"`
}

// LedgerViewList is the control-socket report of retained observations.
type LedgerViewList struct {
	Views    []LedgerSessionInfo `json:"views"`
	Retained int                 `json:"retained"`
	MaxViews int                 `json:"max_views"`
	TTLMS    int64               `json:"ttl_ms"`
}

// LedgerStore keeps the bounded set of retained ledger observations.
type LedgerStore struct {
	mu         sync.Mutex
	clock      *timing.Clock
	maxViews   int
	ttl        time.Duration
	maxEntries int
	seq        uint64
	views      map[string]*LedgerSession
	order      []string // observation ids, oldest first
}

func NewLedgerStore(clock *timing.Clock) *LedgerStore {
	return newLedgerStore(clock, DefaultLedgerMaxViews, DefaultLedgerTTL)
}

// newLedgerStore allows in-package tests to exercise eviction and expiry with
// small, deterministic budgets.
func newLedgerStore(clock *timing.Clock, maxViews int, ttl time.Duration) *LedgerStore {
	if maxViews < 1 {
		maxViews = 1
	}
	if ttl <= 0 {
		ttl = DefaultLedgerTTL
	}
	return &LedgerStore{
		clock:      clock,
		maxViews:   maxViews,
		ttl:        ttl,
		maxEntries: LedgerMaxEntriesPerView,
		views:      make(map[string]*LedgerSession),
	}
}

func (st *LedgerStore) TTL() time.Duration {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ttl
}

func (st *LedgerStore) MaxViews() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.maxViews
}

func (st *LedgerStore) Capacity() (retained, maxViews int) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pruneLocked(st.clock.Now())
	return len(st.order), st.maxViews
}

// Create retains a fresh frozen account and returns its observation handle.
func (st *LedgerStore) Create(selection LedgerSelection, created timing.Reading, generation uint64, entries []LedgerEntry) *LedgerSession {
	st.mu.Lock()
	defer st.mu.Unlock()
	now := st.clock.Now()
	st.pruneLocked(now)
	for len(st.order) >= st.maxViews {
		st.evictLocked(st.order[0])
	}
	st.seq++
	id := fmt.Sprintf("lv-%d", st.seq)
	// Value-copy the rows: LedgerEntry has no reference fields, so the stored
	// account is fully independent of later supervisor mutations.
	stored := make([]LedgerEntry, len(entries))
	copy(stored, entries)
	session := &LedgerSession{
		ID: id, Seq: st.seq, Created: created, Generation: generation,
		Selection: selection, Entries: stored,
		ExpiresAt: now.Add(st.ttl), lastUsed: now,
	}
	st.views[id] = session
	st.order = append(st.order, id)
	return session
}

// Get returns a retained observation and refreshes its LRU position.
// The returned session's Entries are immutable for the lifetime of the view.
func (st *LedgerStore) Get(id string) *LedgerSession {
	st.mu.Lock()
	defer st.mu.Unlock()
	now := st.clock.Now()
	st.pruneLocked(now)
	session := st.views[id]
	if session == nil {
		return nil
	}
	session.lastUsed = now
	st.touchLocked(id)
	return session
}

func (st *LedgerStore) Delete(id string) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.views[id]; !ok {
		return false
	}
	st.evictLocked(id)
	return true
}

func (st *LedgerStore) Len() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pruneLocked(st.clock.Now())
	return len(st.order)
}

func (st *LedgerStore) EntryCount() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	total := 0
	for _, id := range st.order {
		total += len(st.views[id].Entries)
	}
	return total
}

// Prune drops TTL-expired observations and returns how many were removed.
func (st *LedgerStore) Prune() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	before := len(st.order)
	st.pruneLocked(st.clock.Now())
	return before - len(st.order)
}

// List returns compact descriptors in creation order.
func (st *LedgerStore) List() []LedgerSessionInfo {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pruneLocked(st.clock.Now())
	ids := append([]string(nil), st.order...)
	sort.Slice(ids, func(i, j int) bool { return st.views[ids[i]].Seq < st.views[ids[j]].Seq })
	infos := make([]LedgerSessionInfo, 0, len(ids))
	for _, id := range ids {
		session := st.views[id]
		infos = append(infos, session.info(len(st.order), st.maxViews, st.ttl, 0))
	}
	return infos
}

func (st *LedgerStore) Stats() LedgerRetentionStats {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pruneLocked(st.clock.Now())
	entries := 0
	for _, id := range st.order {
		entries += len(st.views[id].Entries)
	}
	return LedgerRetentionStats{
		Views: len(st.order), MaxViews: st.maxViews, Entries: entries,
		MaxEntries: st.maxEntries, TTLMS: st.ttl.Milliseconds(),
	}
}

// SnapshotList returns the retained descriptors and budget under one lock so
// the count and the view list never disagree.
func (st *LedgerStore) SnapshotList() LedgerViewList {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pruneLocked(st.clock.Now())
	ids := append([]string(nil), st.order...)
	sort.Slice(ids, func(i, j int) bool { return st.views[ids[i]].Seq < st.views[ids[j]].Seq })
	infos := make([]LedgerSessionInfo, 0, len(ids))
	for _, id := range ids {
		session := st.views[id]
		infos = append(infos, session.info(len(st.order), st.maxViews, st.ttl, 0))
	}
	return LedgerViewList{
		Views: infos, Retained: len(infos), MaxViews: st.maxViews, TTLMS: st.ttl.Milliseconds(),
	}
}

func (st *LedgerStore) touchLocked(id string) {
	for i, existing := range st.order {
		if existing == id {
			st.order = append(append(st.order[:i], st.order[i+1:]...), id)
			return
		}
	}
}

func (st *LedgerStore) evictLocked(id string) {
	delete(st.views, id)
	for i, existing := range st.order {
		if existing == id {
			st.order = append(st.order[:i], st.order[i+1:]...)
			return
		}
	}
}

func (st *LedgerStore) pruneLocked(now timing.Tick) {
	kept := st.order[:0]
	for _, id := range st.order {
		session := st.views[id]
		if session == nil || now >= session.ExpiresAt {
			delete(st.views, id)
			continue
		}
		kept = append(kept, id)
	}
	st.order = kept
}

func ledgerPageLimit(limit int) int {
	if limit <= 0 {
		return LedgerDefaultLimit
	}
	return min(limit, LedgerPageMaxLimit)
}

// Ledger is the deadline-ledger entry point.
//
//   - A first request without a cursor or handle opens a retained frozen
//     observation of the complete filtered account at that instant; the
//     returned cursor carries the observation id.
//   - A request carrying a session handle (top-level "session" or a
//     session-bearing "after" cursor) continues that exact observation.
//   - A plain legacy cursor without a handle, or "live": true, reads the
//     current live account as before.
func (s *Supervisor) Ledger(filter LedgerFilter) (LedgerPage, error) {
	if err := filter.validate(); err != nil {
		return LedgerPage{}, err
	}
	if filter.Live || strings.EqualFold(strings.TrimSpace(filter.Mode), "live") {
		return s.liveLedger(filter)
	}
	handle := strings.TrimSpace(filter.Session)
	if handle == "" {
		handle = strings.TrimSpace(filter.After.Session)
	}
	if handle != "" {
		return s.resumeLedger(handle, filter)
	}
	if filter.After.Deadline != 0 || filter.After.Job != 0 {
		// Legacy keyset paging against the drifting live account.
		return s.liveLedger(filter)
	}
	return s.openLedger(filter)
}

// OpenLedger always opens a fresh frozen observation, ignoring any handle or
// cursor supplied in the arguments.
func (s *Supervisor) OpenLedger(filter LedgerFilter) (LedgerPage, error) {
	if err := filter.validate(); err != nil {
		return LedgerPage{}, err
	}
	filter.Session = ""
	filter.After = LedgerCursor{}
	filter.Live = false
	filter.Mode = ""
	return s.openLedger(filter)
}

// ResumeLedger continues a retained observation with the given paging
// arguments.
func (s *Supervisor) ResumeLedger(id string, filter LedgerFilter) (LedgerPage, error) {
	if err := filter.validate(); err != nil {
		return LedgerPage{}, err
	}
	return s.resumeLedger(strings.TrimSpace(id), filter)
}

func (s *Supervisor) openLedger(filter LedgerFilter) (LedgerPage, error) {
	selection := filter.Selection()
	reading, generation, entries := s.ledgerAccount(selection)
	session := s.ledger.Create(selection, reading, generation, entries)
	limit := ledgerPageLimit(filter.Limit)
	return s.sessionPage(session, 0, limit), nil
}

func (s *Supervisor) resumeLedger(id string, filter LedgerFilter) (LedgerPage, error) {
	if id == "" {
		return LedgerPage{}, problem("invalid", "ledger observation id is required")
	}
	session := s.ledger.Get(id)
	if session == nil {
		return LedgerPage{}, problem(CodeLedgerObservationExpired,
			"ledger observation %q has expired or been evicted from the finite retention set; open a new ledger view to see the current account", id)
	}
	if !filter.Selection().Equal(session.Selection) {
		return LedgerPage{}, problem(CodeLedgerFilterMismatch,
			"ledger observation %q was opened with filters %s; continuation must reuse the same lane, channel, state and within_ms filters",
			id, formatSelection(session.Selection))
	}
	pos := 0
	if filter.After.Deadline != 0 || filter.After.Job != 0 {
		target := filter.After
		idx := sort.Search(len(session.Entries), func(i int) bool {
			cursor := session.Entries[i].Cursor
			if cursor.Deadline != target.Deadline {
				return cursor.Deadline > target.Deadline
			}
			return cursor.Job >= target.Job
		})
		if idx >= len(session.Entries) ||
			session.Entries[idx].Cursor.Deadline != target.Deadline ||
			session.Entries[idx].Cursor.Job != target.Job {
			return LedgerPage{}, problem(CodeLedgerCursorInvalid,
				"cursor (deadline_tick_ns=%d, job=%d) is not a row of ledger observation %q",
				target.Deadline, target.Job, id)
		}
		pos = idx + 1
	}
	limit := ledgerPageLimit(filter.Limit)
	return s.sessionPage(session, pos, limit), nil
}

// sessionPage materializes one page from the immutable observation. The row
// copies carry the session id in their cursor so that whichever cursor a
// client forwards (page.next or the last row's cursor) keeps the view alive.
func (s *Supervisor) sessionPage(session *LedgerSession, pos, limit int) LedgerPage {
	total := len(session.Entries)
	if pos < 0 {
		pos = 0
	}
	if pos > total {
		pos = total
	}
	end := min(pos+limit, total)
	rows := make([]LedgerEntry, 0, end-pos)
	for i := pos; i < end; i++ {
		row := session.Entries[i] // value copy; never mutate the stored account
		row.Cursor.Session = session.ID
		rows = append(rows, row)
	}
	var next LedgerCursor
	switch {
	case len(rows) > 0:
		next = rows[len(rows)-1].Cursor
	case pos > 0:
		last := session.Entries[pos-1].Cursor
		last.Session = session.ID
		next = last
	default:
		next = LedgerCursor{Session: session.ID}
	}
	retained, maxViews := s.ledger.Capacity()
	info := session.info(retained, maxViews, s.ledger.TTL(), limit)
	page := LedgerPage{
		Reading:          session.Created,
		PolicyGeneration: session.Generation,
		Selected:         total,
		Entries:          rows,
		Next:             next,
		More:             end < total,
		Session:          &info,
		SessionID:        session.ID,
		View:             &info,
		ViewID:           session.ID,
		Snapshot:         &info,
		SnapshotID:       session.ID,
		Observation:      &info,
		ObservationID:    session.ID,
	}
	return page
}

// CloseLedger releases one retained observation early.
func (s *Supervisor) CloseLedger(id string) (bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return false, problem("invalid", "ledger observation id is required")
	}
	return s.ledger.Delete(id), nil
}

// LedgerViews reports the retained observations and retention budget.
func (s *Supervisor) LedgerViews() LedgerViewList {
	return s.ledger.SnapshotList()
}

// LedgerRetention reports the bounded retention usage.
func (s *Supervisor) LedgerRetention() LedgerRetentionStats {
	return s.ledger.Stats()
}

// Compatibility entry points for callers that name the feature "view" or
// "snapshot" rather than "session".
func (s *Supervisor) OpenLedgerView(filter LedgerFilter) (LedgerPage, error) {
	return s.OpenLedger(filter)
}

func (s *Supervisor) SnapshotLedger(filter LedgerFilter) (LedgerPage, error) {
	return s.OpenLedger(filter)
}

func (s *Supervisor) CloseLedgerView(id string) (bool, error) {
	return s.CloseLedger(id)
}

func (s *Supervisor) LedgerSessions() LedgerViewList {
	return s.LedgerViews()
}

// Type/constructor aliases for alternative naming.
type LedgerView = LedgerSession
type LedgerSnapshot = LedgerSession
type LedgerSessionStore = LedgerStore

func NewLedgerSessionStore(clock *timing.Clock) *LedgerStore {
	return NewLedgerStore(clock)
}

func formatSelection(sel LedgerSelection) string {
	parts := make([]string, 0, 4)
	if sel.Lane != "" {
		parts = append(parts, "lane="+string(sel.Lane))
	}
	if sel.Channel != "" {
		parts = append(parts, "channel="+string(sel.Channel))
	}
	if sel.State != "" {
		parts = append(parts, "state="+string(sel.State))
	}
	if sel.WithinMS != 0 {
		parts = append(parts, fmt.Sprintf("within_ms=%d", sel.WithinMS))
	}
	if len(parts) == 0 {
		return "{}"
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// UnmarshalJSON accepts the canonical ledger cursor and the common alias names
// used by review clients and verifiers. It stays permissive about field names
// while keeping the canonical Go shape.
func (c *LedgerCursor) UnmarshalJSON(data []byte) error {
	type wireCursor struct {
		Deadline      timing.Tick `json:"deadline_tick_ns"`
		DeadlineAlt   timing.Tick `json:"deadline_ns"`
		DeadlineKey   timing.Tick `json:"deadline"`
		Job           uint64      `json:"job"`
		JobAlt        uint64      `json:"job_id"`
		ID            uint64      `json:"id"`
		Session       string      `json:"session"`
		SessionID     string      `json:"session_id"`
		View          string      `json:"view"`
		ViewID        string      `json:"view_id"`
		Snapshot      string      `json:"snapshot"`
		SnapshotID    string      `json:"snapshot_id"`
		Observation   string      `json:"observation"`
		ObservationID string      `json:"observation_id"`
		Handle        string      `json:"handle"`
	}
	var w wireCursor
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*c = LedgerCursor{
		Deadline: firstPositiveTick(w.Deadline, w.DeadlineAlt, w.DeadlineKey),
		Job:      firstPositiveUint(w.Job, w.JobAlt, w.ID),
		Session:  firstNonEmpty(w.Session, w.SessionID, w.View, w.ViewID, w.Snapshot, w.SnapshotID, w.Observation, w.ObservationID, w.Handle),
	}
	return nil
}

// UnmarshalJSON accepts the canonical filter fields plus handle/mode aliases.
func (f *LedgerFilter) UnmarshalJSON(data []byte) error {
	type wireFilter struct {
		Lane          policy.Lane    `json:"lane"`
		Channel       policy.Channel `json:"channel"`
		State         Status         `json:"state"`
		WithinMS      int64          `json:"within_ms"`
		After         LedgerCursor   `json:"after"`
		Limit         int            `json:"limit"`
		Session       string         `json:"session"`
		SessionID     string         `json:"session_id"`
		View          string         `json:"view"`
		ViewID        string         `json:"view_id"`
		Snapshot      string         `json:"snapshot"`
		SnapshotID    string         `json:"snapshot_id"`
		Observation   string         `json:"observation"`
		ObservationID string         `json:"observation_id"`
		Handle        string         `json:"handle"`
		ID            string         `json:"id"`
		Live          bool           `json:"live"`
		Mode          string         `json:"mode"`
		Stable        bool           `json:"stable"`
	}
	var w wireFilter
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*f = LedgerFilter{
		Lane:     w.Lane,
		Channel:  w.Channel,
		State:    w.State,
		WithinMS: w.WithinMS,
		After:    w.After,
		Limit:    w.Limit,
		Session: firstNonEmpty(
			w.Session, w.SessionID, w.View, w.ViewID, w.Snapshot, w.SnapshotID,
			w.Observation, w.ObservationID, w.Handle, w.ID,
		),
		Live: w.Live,
		Mode: w.Mode,
	}
	if w.Stable && !w.Live && w.Mode == "" {
		f.Mode = "session"
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func firstPositiveTick(values ...timing.Tick) timing.Tick {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}

func firstPositiveUint(values ...uint64) uint64 {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}
