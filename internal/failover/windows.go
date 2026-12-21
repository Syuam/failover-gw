package failover

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// A request holds one immutable revision, including any later failover hops.
type windows struct {
	path                            string
	mu                              sync.Mutex
	current                         atomic.Pointer[windowRevision]
	previous                        *windowRevision
	source, warning                 string
	primaryOK, backupOK, previousOK bool
}
type windowOverride struct {
	OutputStallSeconds int    `json:"output_stall_seconds"`
	SecondGapSeconds   int    `json:"second_gap_seconds"`
	Channel            string `json:"channel"`
	Model              string `json:"model"`
	Base               int    `json:"base"`
	Nonstream          int    `json:"nonstream"`
}
type windowPolicy struct {
	OutputStallSeconds int              `json:"output_stall_seconds"`
	SecondGapSeconds   int              `json:"second_gap_seconds"`
	Base               int              `json:"base"`
	Nonstream          int              `json:"nonstream"`
	Order              int              `json:"order"`
	Stall              int              `json:"stall"`
	TokensPerSecond    int              `json:"tokens_per_second"`
	MaxExtra           int              `json:"max_extra"`
	Overrides          []windowOverride `json:"overrides"`
}
type windowRevision struct {
	Revision int64        `json:"revision"`
	Policy   windowPolicy `json:"policy"`
	lookup   map[[2]string]windowOverride
}

func (v *windowRevision) resolve(channel, model string) (int, int) {
	b, n := v.Policy.Base, v.Policy.Nonstream
	for _, key := range [][2]string{{channel, ""}, {channel, model}} {
		o := v.lookup[key]
		if o.Base != 0 {
			b = o.Base
		}
		if o.Nonstream != 0 {
			n = o.Nonstream
		}
	}
	return b, n
}
func (v *windowRevision) outputWindows(channel, model string) (time.Duration, time.Duration) {
	stall, gap := v.Policy.OutputStallSeconds, v.Policy.SecondGapSeconds
	for _, key := range [][2]string{{channel, ""}, {channel, model}} {
		o := v.lookup[key]
		if o.OutputStallSeconds != 0 {
			stall = o.OutputStallSeconds
		}
		if o.SecondGapSeconds != 0 {
			gap = o.SecondGapSeconds
		}
	}
	return time.Duration(stall) * time.Second, time.Duration(gap) * time.Second
}

func (v *windowRevision) budget(channel, model string, stream bool, tokens int) time.Duration {
	b, n := v.resolve(channel, model)
	if !stream {
		return time.Duration(n) * time.Second
	}
	return time.Duration(b)*time.Second + min(time.Duration(v.Policy.MaxExtra)*time.Second, time.Duration(tokens)*time.Second/time.Duration(v.Policy.TokensPerSecond))
}

func (e *Engine) prepareWindows(v *windowRevision, checkRoutes bool) error {
	// Older revisions predate both watchdogs.
	if v.Policy.OutputStallSeconds == 0 {
		v.Policy.OutputStallSeconds = 60
	}
	if v.Policy.SecondGapSeconds == 0 {
		v.Policy.SecondGapSeconds = 10
	}
	p := v.Policy
	validOutput := func(n int) bool { return n >= 1 && n <= 600 }
	if !validOutput(p.OutputStallSeconds) || !validOutput(p.SecondGapSeconds) {
		return errors.New("输出停顿和第二段间隔须为 1–600 秒")
	}
	valid := func(n int) bool { return n >= 1 && n <= min(p.Order, 600) }
	if v.Revision < 0 || v.Revision >= 1<<53-1 || !valid(p.Base) || !valid(p.Nonstream) || p.Order > 1800 || p.Stall < 1 || p.Stall > 600 || p.TokensPerSecond < 1 || p.TokensPerSecond > 1000000 || p.MaxExtra < 0 || p.MaxExtra > 300 || p.Overrides == nil {
		return errors.New("无效的全局窗口、动态加时或版本")
	}
	if checkRoutes && p.Stall > p.Order {
		return errors.New("停顿窗口不能超过整单时限")
	}
	var routes map[[2]string]bool
	if checkRoutes && len(p.Overrides) > 0 {
		_, routes = e.windowChains()
	}
	v.lookup = make(map[[2]string]windowOverride, len(p.Overrides))
	for _, o := range p.Overrides {
		key := [2]string{o.Channel, o.Model}
		_, duplicate := v.lookup[key]
		if duplicate || o.Channel == "" || (o.Base == 0 && o.Nonstream == 0 && o.OutputStallSeconds == 0 && o.SecondGapSeconds == 0) ||
			o.Base != 0 && !valid(o.Base) || o.Nonstream != 0 && !valid(o.Nonstream) ||
			o.OutputStallSeconds != 0 && !validOutput(o.OutputStallSeconds) || o.SecondGapSeconds != 0 && !validOutput(o.SecondGapSeconds) {
			return errors.New("重复或无效的渠道窗口")
		}
		if checkRoutes {
			_, exists := e.cfg.UpstreamByName(o.Channel)
			if !exists || o.Model != "" && !routes[key] {
				return errors.New("渠道或模型已变更，请刷新并移除无效配置")
			}
		}
		v.lookup[key] = o
	}
	return nil
}

func (e *Engine) staticWindows() *windowRevision {
	var v windowRevision
	c := e.cfg
	seconds := func(d time.Duration) int { return int((d + time.Second - 1) / time.Second) }
	p := windowPolicy{Base: seconds(c.Window.D()), Nonstream: seconds(c.NonStreamWindow.D()), Order: seconds(c.OrderTimeout.D()), Stall: seconds(c.StallTimeout.D()), TokensPerSecond: 10000, Overrides: []windowOverride{}}
	p.OutputStallSeconds, p.SecondGapSeconds = c.OutputStallSeconds, c.SecondGapSeconds
	if p.OutputStallSeconds == 0 {
		p.OutputStallSeconds = 60
	}
	if p.SecondGapSeconds == 0 {
		p.SecondGapSeconds = 10
	}
	if c.WindowPer1K > 0 {
		p.TokensPerSecond = max(1, int(1000*time.Second/c.WindowPer1K.D()))
		p.MaxExtra = seconds(c.WindowMaxExtra.D())
	}
	for _, up := range c.Upstreams {
		if up.Window > 0 {
			n := seconds(up.Window.D())
			p.Overrides = append(p.Overrides, windowOverride{Channel: up.Name, Base: n, Nonstream: n})
		}
	}
	for _, model := range c.ModelNames() {
		for _, t := range c.Models[model] {
			if t.Window > 0 {
				n := seconds(t.Window.D())
				p.Overrides = append(p.Overrides, windowOverride{Channel: t.Upstream, Model: model, Base: n, Nonstream: n})
			}
		}
	}
	// Legacy configs can have subsecond or longer-than-order windows.
	// Keep those exact until the first explicitly validated publication.
	v.Policy = p
	v.lookup = make(map[[2]string]windowOverride)
	for _, o := range p.Overrides {
		v.lookup[[2]string{o.Channel, o.Model}] = o
	}
	return &v
}

func writeWindowFile(path string, v any) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".windows-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(v)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func decodeWindows(r io.Reader, dest any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if dec.Decode(dest) != nil || dec.Decode(new(any)) != io.EOF {
		return errors.New("窗口文件格式错误")
	}
	return nil
}

func (e *Engine) readWindowFile(path string) *windowRevision {
	data, err := os.ReadFile(path)
	v := &windowRevision{Policy: windowPolicy{MaxExtra: -1}}
	if err != nil || decodeWindows(bytes.NewReader(data), v) != nil || v.Revision < 1 || e.prepareWindows(v, false) != nil {
		return nil
	}
	return v
}

func (e *Engine) LoadWindows(path string) error {
	w := &e.windows
	w.mu.Lock()
	defer w.mu.Unlock()
	w.path = path
	e.loadAffinity()
	e.checkWindowsLocked()
	return nil
}

// CheckWindows runs outside the request path. Only a cold start takes policy
// from disk; a running engine never loses its immutable published snapshot.
func (e *Engine) CheckWindows() {
	w := &e.windows
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.current.Load() != nil {
		e.checkWindowsLocked()
	}
}

func (e *Engine) warnWindows(msg string) {
	w := &e.windows
	if w.warning != msg {
		e.log.Warn("window policy recovery", "source", w.source, "warning", msg)
		w.warning = msg
	}
}

func (e *Engine) checkWindowsLocked() {
	w := &e.windows
	v := w.current.Load()
	cold := v == nil
	main := e.readWindowFile(w.path)
	bak := e.readWindowFile(w.path + ".bak")
	prev := e.readWindowFile(w.path + ".prev")
	if cold {
		v, w.source = main, "primary"
		if bak != nil && (v == nil || bak.Revision > v.Revision) {
			v, w.source = bak, "backup"
		}
		if prev != nil && (v == nil || prev.Revision > v.Revision) {
			v, w.source = prev, "previous"
		}
		if v == nil {
			v, w.source = e.staticWindows(), "static"
			e.warnWindows("未找到有效窗口文件或备份，使用静态配置；请核对后发布")
		}
		w.current.Store(v)
	}
	if v.Revision == 0 {
		return
	}
	// A crash between committing the primary and refreshing its mirror can
	// leave the last good previous revision in either of the two files.
	if w.previous == nil {
		for _, candidate := range []*windowRevision{prev, bak, main} {
			if candidate != nil && candidate.Revision == v.Revision-1 {
				w.previous = candidate
				break
			}
		}
	}
	w.primaryOK, w.backupOK = reflect.DeepEqual(main, v), reflect.DeepEqual(bak, v)
	w.previousOK = w.previous != nil && reflect.DeepEqual(prev, w.previous)
	if w.primaryOK && w.backupOK && (w.previousOK || v.Revision == 1) {
		return
	}
	if !cold && (!w.primaryOK || !w.backupOK) {
		w.source = "memory"
	}
	repair := func(path string, data *windowRevision) bool {
		if err := writeWindowFile(path, data); err != nil {
			e.log.Error("repair windows", "path", path, "err", err)
			return false
		}
		return true
	}
	if !w.previousOK && w.previous != nil {
		w.previousOK = repair(w.path+".prev", w.previous)
	}
	if !w.primaryOK {
		w.primaryOK = repair(w.path, v)
	}
	if !w.backupOK {
		w.backupOK = repair(w.path+".bak", v)
	}
	switch {
	case !w.primaryOK || !w.backupOK:
		e.warnWindows("主文件或镜像修复失败，当前策略仍在内存中生效，请检查磁盘和权限")
	case !w.previousOK && v.Revision > 1:
		e.warnWindows("主文件与镜像已同步，但缺少有效前一版，暂不可回退")
	default:
		e.warnWindows("窗口文件缺失、损坏或不一致，已自动修复；请核对当前版本")
	}
}

// Stage the previous revision before committing the primary. If the primary
// fails, restore the rollback slot; a mirror failure after commit is reported
// as degraded redundancy, never as a rejected publication.
func (e *Engine) publishWindows(old, next *windowRevision) error {
	w := &e.windows
	if old.Revision > 0 {
		if err := writeWindowFile(w.path+".prev", old); err != nil {
			return err
		}
	}
	if err := writeWindowFile(w.path, next); err != nil {
		if w.previous != nil {
			if restoreErr := writeWindowFile(w.path+".prev", w.previous); restoreErr != nil {
				w.previousOK = false
				e.warnWindows("前一版恢复失败，请检查磁盘和权限")
			}
		}
		return err
	}
	w.current.Store(next)
	w.source, w.warning, w.primaryOK = "primary", "", true
	if old.Revision > 0 {
		w.previous, w.previousOK = old, true
	}
	err := writeWindowFile(w.path+".bak", next)
	w.backupOK = err == nil
	if err != nil {
		e.log.Error("mirror windows", "err", err)
		e.warnWindows("已发布，但最新镜像写入失败，请检查磁盘和权限")
	}
	return nil
}

type windowChain struct {
	Model    string   `json:"model"`
	Group    string   `json:"group"`
	Channels []string `json:"channels"`
}

// All healthy candidates can participate in a normal Chat request. Keep key
// scopes separate: mutually exclusive attachments must never be summed.
func (e *Engine) windowChains() ([]windowChain, map[[2]string]bool) {
	chains := []windowChain{}
	routes := map[[2]string]bool{}
	keys := append([]APIKey{{Name: "默认"}}, e.keys.List()...)
	for _, m := range e.cfg.ModelNames() {
		for _, key := range keys {
			if key.Disabled || !key.allowsModel(m) {
				continue
			}
			scope := key.Models[m]
			chain := windowChain{Model: m, Group: key.Name}
			for _, t := range e.withAttached(m, e.cfg.Targets(m), scope) {
				if !key.allows(t.Upstream) || len(scope.Upstreams) > 0 && !slices.Contains(scope.Upstreams, t.Upstream) {
					continue
				}
				if _, ok := e.cfg.UpstreamByName(t.Upstream); !ok {
					continue
				}
				chain.Channels = append(chain.Channels, t.Upstream)
				routes[[2]string{t.Upstream, m}] = true
			}
			if len(chain.Channels) > 0 {
				chains = append(chains, chain)
			}
		}
	}
	return chains, routes
}

type windowUpdate struct {
	Revision *int64          `json:"revision"`
	Rollback bool            `json:"rollback"`
	Policy   json.RawMessage `json:"policy"`
}

func (e *Engine) updateWindows(req windowUpdate) (int, string) {
	w := &e.windows
	old := w.current.Load()
	if req.Revision == nil || req.Rollback == (req.Policy != nil) {
		return 400, "请指定版本，并仅提交策略或回退请求"
	}
	if old.Revision != *req.Revision {
		return 409, "配置已更新，请重新加载"
	}
	next := &windowRevision{Revision: old.Revision + 1, Policy: windowPolicy{MaxExtra: -1}}
	if req.Rollback {
		if w.previous == nil || !w.previousOK {
			return 409, "没有可用的前一版"
		}
		next.Policy = w.previous.Policy
	} else if decodeWindows(bytes.NewReader(req.Policy), &next.Policy) != nil {
		return 400, "策略格式错误"
	}
	if err := e.prepareWindows(next, true); err != nil {
		return 400, err.Error()
	}
	if err := e.publishWindows(old, next); err != nil {
		e.log.Error("save windows", "err", err)
		return 500, "保存失败，原策略未变"
	}
	e.log.Info("window policy published", "revision", next.Revision, "rollback", req.Rollback, "overrides", len(next.Policy.Overrides))
	return 200, ""
}

func (e *Engine) AdminWindows(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fail := func(code int, msg string) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
	}
	state := &e.windows
	if state.current.Load() == nil {
		fail(503, "未加载超时策略")
		return
	}
	var req windowUpdate
	if r.Method == http.MethodPut && decodeWindows(r.Body, &req) != nil {
		fail(400, "格式错误")
		return
	}
	state.mu.Lock()
	e.checkWindowsLocked()
	if r.Method == http.MethodPut {
		if code, msg := e.updateWindows(req); code != 200 {
			state.mu.Unlock()
			fail(code, msg)
			return
		}
	}
	v := state.current.Load()
	var previous int64
	if state.previousOK {
		previous = state.previous.Revision
	}
	response := map[string]any{
		"revision": v.Revision, "policy": v.Policy, "persistent": state.path != "",
		"source": state.source, "warning": state.warning, "previous_revision": previous,
		"primary_ok": state.primaryOK, "backup_ok": state.backupOK, "previous_ok": state.previousOK,
		"single_nonstream": e.cfg.SingleNonStreamWindow.D().Seconds(),
	}
	if fi, err := os.Stat(state.path); err == nil && state.primaryOK {
		response["updated_at"] = fi.ModTime().UnixMilli()
	}
	state.mu.Unlock()
	stats := e.windowStats(v.Policy.TokensPerSecond, v.Policy.MaxExtra)
	chains, routes := e.windowChains()
	rows := make([]map[string]any, 0, len(routes))
	for _, chain := range chains {
		for _, channel := range chain.Channels {
			key := [2]string{channel, chain.Model}
			if !routes[key] {
				continue
			}
			delete(routes, key)
			b, n := v.resolve(channel, chain.Model)
			stall, gap := v.outputWindows(channel, chain.Model)
			s := stats[key]
			rows = append(rows, map[string]any{
				"channel": channel, "model": chain.Model, "base": b, "nonstream": n,
				"output_stall_seconds": stall.Seconds(), "second_gap_seconds": gap.Seconds(),
				"n": s.N, "p50": s.P50, "p95": s.P95, "p99": s.P99, "suggested": s.Suggested,
			})
		}
	}
	response["channels"], response["chains"] = rows, chains
	_ = json.NewEncoder(w).Encode(response)
}
