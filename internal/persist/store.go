package persist

import (
	"encoding/json"
	"errors"
	"github.com/Syuam/failover-gw/internal/failover"
	"strconv"
	"time"
)

// Store exposes Redis operations. The engine hydrates runtime state once
// at startup and writes changes via Writer, not a distributed cache.
type Store struct {
	c      *Client
	prefix string
	now    func() time.Time
}

func NewStore(c *Client, prefix string) *Store {
	return &Store{c: c, prefix: prefix, now: time.Now}
}

func (s *Store) key(parts ...string) string {
	out := s.prefix
	for _, p := range parts {
		out += ":" + p
	}
	return out
}

// ---------------- health / cooldown ----------------

type HealthState struct {
	Fails      int   `json:"fails"`
	UntilMs    int64 `json:"until_ms"` // unix ms; cooling deadline
	ProbeSince int64 `json:"probe_ms"` // unix ms; revalidation slot holder timestamp
}

func (s *Store) healthKey(upstream string) string { return s.key("health", upstream) }

// HealthAdmit mirrors failover.Health.Admit semantics against shared state.
// ok=false means cooling; cooling=true with ok=true means the cooldown
// expired but the probe slot is taken or free — hop-time TryProbe arbitrates.
func (s *Store) HealthAdmit(upstream string, probeTTL time.Duration) (ok, cooling bool, err error) {
	raw, err := s.c.Get(s.healthKey(upstream))
	if err != nil {
		return true, false, err
	}
	if raw == "" {
		return true, false, nil
	}
	var st HealthState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return true, false, nil
	}
	nowMs := s.now().UnixMilli()
	if nowMs < st.UntilMs {
		return false, true, nil
	}
	if st.ProbeSince > 0 && nowMs < st.ProbeSince+probeTTL.Milliseconds() {
		return true, true, nil
	}
	return true, false, nil
}

// probeScript atomically acquires the revalidation slot iff no live holder
// exists. Returns 1 on acquisition, 0 when another hop holds it.
const probeScript = `
local raw = redis.call('GET', KEYS[1])
local st = {fails=0, until_ms=0, probe_ms=0}
if raw then
  local ok, decoded = pcall(cjson.decode, raw)
  if ok and type(decoded) == 'table' then st = decoded end
end
local nowms = tonumber(ARGV[1])
local ttlms = tonumber(ARGV[2])
if st.probe_ms and st.probe_ms > 0 and nowms < st.probe_ms + ttlms then
  return 0
end
st.probe_ms = nowms
redis.call('SET', KEYS[1], cjson.encode(st), 'EX', tonumber(ARGV[3]))
return 1
`

// HealthTryProbe atomically acquires the singleflight slot. True also when
// there is no failure history or the upstream is still cooling (the plan
// filters those paths anyway — the slot exists strictly for post-cooldown
// revalidation).
func (s *Store) HealthTryProbe(upstream string, probeTTL, stateTTL time.Duration) (bool, error) {
	v, err := s.c.Do("EVAL", probeScript, "1", s.healthKey(upstream),
		strconv.FormatInt(s.now().UnixMilli(), 10),
		strconv.FormatInt(probeTTL.Milliseconds(), 10),
		strconv.Itoa(int(stateTTL.Seconds())))
	if err != nil {
		return true, err
	}
	n, _ := v.(int64)
	if n == 1 {
		return true, nil
	}
	if n == 0 {
		return false, nil
	}
	return true, nil
}

// HealthSuccess clears failure history.
func (s *Store) HealthSuccess(upstream string) error {
	_, err := s.c.Do("DEL", s.healthKey(upstream))
	return err
}

// HealthEndProbe clears the probe slot without judging.
func (s *Store) HealthEndProbe(upstream string, stateTTL time.Duration) error {
	// cheap non-atomic clear: worst case a stale slot lingers one probeTTL,
	// which is the documented fallback behavior anyway
	raw, err := s.c.Get(s.healthKey(upstream))
	if err != nil || raw == "" {
		return err
	}
	var st HealthState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return nil
	}
	st.ProbeSince = 0
	buf, _ := json.Marshal(st)
	return s.c.SetEx(s.healthKey(upstream), string(buf), int(stateTTL.Seconds()))
}

// HealthFail records a failure with escalating cooldown, returning the
// applied cooldown. Done as read-modify-write: two concurrent failures may
// lose one escalation step, which is acceptable — both cool the upstream.
func (s *Store) HealthFail(upstream string, base, max, stateTTL time.Duration) (time.Duration, error) {
	raw, _ := s.c.Get(s.healthKey(upstream))
	var st HealthState
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &st)
	}
	st.Fails++
	st.ProbeSince = 0
	cd := base
	for i := 1; i < st.Fails && cd < max; i++ {
		cd *= 2
	}
	if cd > max {
		cd = max
	}
	st.UntilMs = s.now().Add(cd).UnixMilli()
	buf, _ := json.Marshal(st)
	err := s.c.SetEx(s.healthKey(upstream), string(buf), int(stateTTL.Seconds()))
	return cd, err
}

// HealthSnapshot lists states for /healthz.
func (s *Store) HealthSnapshot() (map[string]string, error) {
	keys, err := s.c.Scan(s.key("health", "*"))
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	nowMs := s.now().UnixMilli()
	for _, k := range keys {
		raw, err := s.c.Get(k)
		if err != nil || raw == "" {
			continue
		}
		var st HealthState
		if json.Unmarshal([]byte(raw), &st) != nil {
			continue
		}
		name := k[len(s.key("health", "")):]
		if nowMs < st.UntilMs {
			out[name] = "cooling until " + time.UnixMilli(st.UntilMs).UTC().Format(time.RFC3339)
		} else {
			out[name] = "ok"
		}
	}
	return out, nil
}

// ---------------- sticky sessions ----------------

type StickyState struct {
	Upstream   string           `json:"upstream"`
	BetrayedMs map[string]int64 `json:"betrayed_ms"` // upstream -> expiry unix ms
}

func (s *Store) stickyKey(seed uint64) string {
	return s.key("sticky", strconv.FormatUint(seed, 36))
}

// StickyGet returns the remembered home and betrayal map for a conversation.
func (s *Store) StickyGet(seed uint64) (*StickyState, error) {
	raw, err := s.c.Get(s.stickyKey(seed))
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	var st StickyState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return nil, nil
	}
	return &st, nil
}

// stickyMergeScript atomically merges home/betray/forgive updates into the
// conversation record. Atomicity matters when parallel requests of the same
// thread race: without Lua, one betrayal could overwrite another's.
const stickyMergeScript = `
local raw = redis.call('GET', KEYS[1])
local st = {upstream='', betrayed_ms={}}
if raw then
  local ok, decoded = pcall(cjson.decode, raw)
  if ok and type(decoded) == 'table' then
    if decoded.upstream then st.upstream = decoded.upstream end
    if decoded.betrayed_ms then st.betrayed_ms = decoded.betrayed_ms end
  end
end
local op = ARGV[1]
local upstream = ARGV[2]
local expms = tonumber(ARGV[3])
if op == 'home' then
  st.upstream = upstream
elseif op == 'betray' then
  st.betrayed_ms[upstream] = expms
elseif op == 'forgive' then
  st.betrayed_ms[upstream] = nil
end
redis.call('SET', KEYS[1], cjson.encode(st), 'EX', tonumber(ARGV[4]))
return 1
`

// StickyUpdate merges one operation into the conversation record:
// op ∈ home | betray | forgive. expMs is the absolute expiry (unix ms) used
// for betray entries and the key TTL.
func (s *Store) StickyUpdate(seed uint64, op, upstream string, expMs int64, ttl time.Duration) error {
	_, err := s.c.Do("EVAL", stickyMergeScript, "1", s.stickyKey(seed),
		op, upstream, strconv.FormatInt(expMs, 10), strconv.Itoa(int(ttl.Seconds())))
	return err
}

// ---------------- measured evidence ----------------

type StatsState struct {
	SR      float64 `json:"sr"`
	TTFT    float64 `json:"ttft"`
	N       uint64  `json:"n"`
	LastObs int64   `json:"obs_ms"`
}

func (s *Store) statsKey(upstream string) string { return s.key("stats", upstream) }

// StatsRead returns the evidence record, or nil when unknown.
func (s *Store) StatsRead(upstream string) (*StatsState, error) {
	raw, err := s.c.Get(s.statsKey(upstream))
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	var st StatsState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return nil, nil
	}
	return &st, nil
}

// StatsWrite stores an evidence record.
func (s *Store) StatsWrite(upstream string, st *StatsState, ttl time.Duration) error {
	buf, _ := json.Marshal(st)
	return s.c.SetEx(s.statsKey(upstream), string(buf), int(ttl.Seconds()))
}

// StatsScan lists all upstreams with evidence records.
func (s *Store) StatsScan() ([]string, error) {
	keys, err := s.c.Scan(s.key("stats", "*"))
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(keys))
	prefix := s.key("stats", "")
	for _, k := range keys {
		out = append(out, k[len(prefix):])
	}
	return out, nil
}

// ---------------- hydration readers ----------------

// HealthScan reads all health records for startup hydration, converting to
// failover-shaped exports without importing that package (persistence stays
// decoupled; the engine maps these onto its own types).
func (s *Store) HealthScan() ([]failover.HealthExport, error) {
	keys, err := s.c.Scan(s.key("health", "*"))
	if err != nil {
		return nil, err
	}
	out := make([]failover.HealthExport, 0, len(keys))
	nowMs := s.now().UnixMilli()
	prefix := s.key("health", "")
	for _, k := range keys {
		raw, err := s.c.Get(k)
		if err != nil || raw == "" {
			continue
		}
		var st HealthState
		if json.Unmarshal([]byte(raw), &st) != nil {
			continue
		}
		var cooling int64
		if st.UntilMs > nowMs {
			cooling = st.UntilMs - nowMs
		}
		out = append(out, failover.HealthExport{Name: k[len(prefix):], Fails: st.Fails, CoolingMs: cooling})
	}
	return out, nil
}

// StickyScan reads all live conversation memories.
func (s *Store) StickyScan() ([]failover.StickyExport, error) {
	keys, err := s.c.Scan(s.key("sticky", "*"))
	if err != nil {
		return nil, err
	}
	out := make([]failover.StickyExport, 0, len(keys))
	nowMs := s.now().UnixMilli()
	prefix := s.key("sticky", "")
	for _, k := range keys {
		raw, err := s.c.Get(k)
		if err != nil || raw == "" {
			continue
		}
		var st StickyState
		if json.Unmarshal([]byte(raw), &st) != nil || st.Upstream == "" {
			continue
		}
		seed, err := strconv.ParseUint(k[len(prefix):], 36, 64)
		if err != nil {
			continue
		}
		betrayed := map[string]int64{}
		for up, expMs := range st.BetrayedMs {
			if expMs > nowMs {
				betrayed[up] = expMs - nowMs
			}
		}
		// remaining home life comes from the key's own TTL — without it the
		// hydrated memory would expire instantly, defeating persistence
		homeMs := int64(0)
		if v, err := s.c.Do("TTL", k); err == nil {
			if secs, ok := v.(int64); ok && secs > 0 {
				homeMs = secs * 1000
			}
		}
		out = append(out, failover.StickyExport{Seed: seed, Upstream: st.Upstream, HomeMs: homeMs, BetrayedMs: betrayed})
	}
	return out, nil
}

// StatsScanAll reads all evidence records.
func (s *Store) StatsScanAll() ([]failover.StatsExport, error) {
	names, err := s.StatsScan()
	if err != nil {
		return nil, err
	}
	out := make([]failover.StatsExport, 0, len(names))
	nowMs := s.now().UnixMilli()
	for _, name := range names {
		st, err := s.StatsRead(name)
		if err != nil || st == nil {
			continue
		}
		out = append(out, failover.StatsExport{Name: name, SR: st.SR, TTFT: st.TTFT, N: st.N, AgeMs: nowMs - st.LastObs})
	}
	return out, nil
}

// LegacyKeys is used only by explicit offline migration. The old writer
// omitted model scopes, so restored keys require review before activation.
func (s *Store) LegacyKeys() ([]failover.APIKey, error) {
	keys, err := s.c.Scan(s.key("key", "*"))
	if err != nil {
		return nil, err
	}
	var out []failover.APIKey
	seen := map[string]bool{}
	for _, key := range keys {
		if seen[key] {
			continue
		}
		seen[key] = true // SCAN may repeat keys
		raw, err := s.c.Get(key)
		if err != nil {
			return nil, err
		}
		var old struct {
			ID, Name string
			Bindings []string
			Created  int64 `json:"created_at"`
			Models   map[string]failover.KeyModelScope
		}
		if json.Unmarshal([]byte(raw), &old) != nil || old.ID == "" || key != s.key("key", old.ID) {
			return nil, errors.New("invalid legacy key record")
		}
		out = append(out, failover.APIKey{ID: failover.KeyHandle(old.ID), Name: old.Name, Disabled: true, Bindings: old.Bindings, Models: old.Models, CreatedAt: time.Unix(old.Created, 0)})
	}
	return out, nil
}
