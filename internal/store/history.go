package store

import (
	"encoding/json"
	"fmt"
	"math"
)

func (db *DB) InsertHistory(runID string, step int, data json.RawMessage) error {
	return db.InsertHistoryBatch(runID, []struct {
		Step int
		Data json.RawMessage
	}{{Step: step, Data: data}})
}

func (db *DB) InsertHistoryBatch(runID string, rows []struct {
	Step int
	Data json.RawMessage
}) error {
	if len(rows) == 0 {
		return nil
	}
	entry := walEntry{RunID: runID}
	for _, r := range rows {
		entry.History = append(entry.History, walHistoryRow{Step: r.Step, Data: r.Data})
	}
	return db.wal.Append(entry)
}

type parsedScalar struct {
	step  int
	key   string
	value float64
	xStep *float64
}

type parsedHistogram struct {
	step  int
	key   string
	xStep *float64
	bins  string
	vals  string
}

// wandbHistoryStep 从历史 JSON 取出客户端传入的训练 step。优先 `_step`（wandb.log(step=)），其次 `step`；都没有时用 file_stream 行号。
// wandbHistoryStep reads the client training step from a history line. It prefers `_step` (wandb.log(step=)), then `step`, else the file_stream offset.
func wandbHistoryStep(obj map[string]json.RawMessage, fallback int) (int, *float64) {
	// Agent: wandb 把 run.log(..., step=N) 写成 `_step`，不是 file_stream 的行偏移。
	for _, key := range []string{"_step", "step"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var v float64
		if json.Unmarshal(raw, &v) != nil {
			continue
		}
		x := v
		return int(v), &x
	}
	return fallback, nil
}

func parseHistoryRows(rows []struct {
	Step int
	Data json.RawMessage
}) ([]parsedScalar, []parsedHistogram) {
	var scalars []parsedScalar
	var histograms []parsedHistogram

	for _, r := range rows {
		var obj map[string]json.RawMessage
		if json.Unmarshal(r.Data, &obj) != nil {
			continue
		}

		// Agent: 主键 step 与图表 x 轴都用 wandb 传入的 step，避免 /runs/ 从 0 起画。
		step, xStep := wandbHistoryStep(obj, r.Step)

		for key, raw := range obj {
			if len(key) > 0 && key[0] == '_' || key == "step" {
				continue
			}
			var v float64
			if json.Unmarshal(raw, &v) == nil {
				scalars = append(scalars, parsedScalar{step: step, key: key, value: v, xStep: xStep})
				continue
			}
			var histObj struct {
				Type   string    `json:"_type"`
				Bins   []float64 `json:"bins"`
				Values []float64 `json:"values"`
			}
			if json.Unmarshal(raw, &histObj) == nil && histObj.Type == "histogram" && len(histObj.Bins) >= 2 && len(histObj.Values) > 0 {
				binsJSON, _ := json.Marshal(histObj.Bins)
				valsJSON, _ := json.Marshal(histObj.Values)
				histograms = append(histograms, parsedHistogram{step: step, key: key, xStep: xStep, bins: string(binsJSON), vals: string(valsJSON)})
			}
		}
	}
	return scalars, histograms
}

const (
	multiRowSize = 100
	txChunkSize  = 100000 // max rows per transaction
)

func (db *DB) flushScalars(runID string, scalars []parsedScalar) error {
	keySet := map[string]struct{}{}

	for txStart := 0; txStart < len(scalars); txStart += txChunkSize {
		txEnd := txStart + txChunkSize
		if txEnd > len(scalars) {
			txEnd = len(scalars)
		}
		txSlice := scalars[txStart:txEnd]

		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin tx: %w", err)
		}
		txStepSet := map[int]struct{}{}
		// Agent: 批量插入按 100 行和包大小拆开，语句由 sql_manager 按引擎改写。
		args := make([]any, 0, len(txSlice)*5)
		for _, s := range txSlice {
			args = append(args, runID, s.step, s.key, s.value, s.xStep)
			keySet[s.key] = struct{}{}
			txStepSet[s.step] = struct{}{}
		}
		if err := db.execIgnoreBatches(tx, SQLInsertScalarsPrefix, "(?,?,?,?,?)", 5, args); err != nil {
			tx.Rollback()
			return fmt.Errorf("insert scalars: %w", err)
		}

		if len(txStepSet) > 0 {
			stepArgs := make([]any, 0, len(txStepSet)*2)
			for step := range txStepSet {
				stepArgs = append(stepArgs, runID, step)
			}
			if err := db.execIgnoreBatches(tx, SQLInsertRunStepsPrefix, "(?,?)", 2, stepArgs); err != nil {
				tx.Rollback()
				return fmt.Errorf("insert run_steps: %w", err)
			}
		}

		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit scalars: %w", err)
		}

	}

	// Insert new keys into run_keys (small, separate tx)
	if len(keySet) > 0 {
		// Agent: 指标名批量写入，超包时由 execIgnoreBatches 拆开。
		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin keys tx: %w", err)
		}
		args := make([]any, 0, len(keySet)*2)
		for k := range keySet {
			args = append(args, runID, k)
		}
		if err := db.execIgnoreBatches(tx, SQLInsertRunKeysPrefix, "(?,?)", 2, args); err != nil {
			tx.Rollback()
			return fmt.Errorf("insert run_keys: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit run_keys: %w", err)
		}
	}

	return nil
}

func (db *DB) flushHistograms(runID string, histograms []parsedHistogram) error {
	for txStart := 0; txStart < len(histograms); txStart += txChunkSize {
		txEnd := txStart + txChunkSize
		if txEnd > len(histograms) {
			txEnd = len(histograms)
		}
		txSlice := histograms[txStart:txEnd]

		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin tx: %w", err)
		}
		// Agent: 先按 100 行切开，execIgnoreBatches 再按包大小拆小。
		for i := 0; i < len(txSlice); i += multiRowSize {
			end := i + multiRowSize
			if end > len(txSlice) {
				end = len(txSlice)
			}
			chunk := txSlice[i:end]
			args := make([]any, 0, len(chunk)*6)
			for _, hh := range chunk {
				args = append(args, runID, hh.step, hh.key, hh.xStep, hh.bins, hh.vals)
			}
			if err := db.execIgnoreBatches(tx, SQLInsertHistsPrefix, "(?,?,?,?,?,?)", 6, args); err != nil {
				tx.Rollback()
				return fmt.Errorf("insert histograms: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit histograms: %w", err)
		}

	}
	return nil
}

func (db *DB) flushEvents(runID string, events []eventItem) error {
	for txStart := 0; txStart < len(events); txStart += txChunkSize {
		txEnd := txStart + txChunkSize
		if txEnd > len(events) {
			txEnd = len(events)
		}
		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin tx: %w", err)
		}
		// Agent: 准备语句也走当前引擎的写法。
		stmt, err := tx.Prepare(db.SQL(SQLInsertSysEvent))
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("prepare events: %w", err)
		}
		for _, e := range events[txStart:txEnd] {
			if _, err := stmt.Exec(runID, e.lineNum, e.data); err != nil {
				stmt.Close()
				tx.Rollback()
				return fmt.Errorf("insert event %d: %w", e.lineNum, err)
			}
		}
		stmt.Close()
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit events: %w", err)
		}

	}
	return nil
}

func (db *DB) flushLogs(runID string, logs []logItem) error {
	for txStart := 0; txStart < len(logs); txStart += txChunkSize {
		txEnd := txStart + txChunkSize
		if txEnd > len(logs) {
			txEnd = len(logs)
		}
		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin tx: %w", err)
		}
		// Agent: 准备语句也走当前引擎的写法。
		stmt, err := tx.Prepare(db.SQL(SQLInsertConsLog))
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("prepare logs: %w", err)
		}
		for _, l := range logs[txStart:txEnd] {
			if _, err := stmt.Exec(runID, l.lineNum, l.line); err != nil {
				stmt.Close()
				tx.Rollback()
				return fmt.Errorf("insert log %d: %w", l.lineNum, err)
			}
		}
		stmt.Close()
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit logs: %w", err)
		}
	}
	return nil
}

// GetHistoryKeys 返回这个 run 要画成图表的指标名。define_metric 标成 hidden 的名字不返回，
// 被 define_metric 用作自定义横轴的名字也不返回：它们自己的图只是横轴随内部 step 的变化。
// 两类数据都还在库里，显式按名字查询仍然拿得到。
// GetHistoryKeys returns the metric names to draw as charts. Names marked hidden by define_metric
// are omitted, and so are metrics used as a custom x-axis: their own chart is just the axis plotted
// against the internal step. Both remain queryable by explicit name.
func (db *DB) GetHistoryKeys(runID string) ([]string, error) {
	rows, err := db.Query(db.SQL(SQLSelectRunKeys), runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	keys := []string{}
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Agent: hidden 只影响图表和键列表，不删库里的值。
	rules, err := db.metricRulesForRun(runID)
	if err != nil {
		return nil, err
	}
	if rules.empty() {
		return keys, nil
	}
	// Agent: 横轴指标同样只从图表列表里拿掉，库里仍保留，别的曲线和 Max Step 还要用它。
	axes := map[string]struct{}{}
	for _, name := range axisNames(rules) {
		axes[name] = struct{}{}
	}
	visible := keys[:0]
	for _, key := range keys {
		if rules.hidden(key) {
			continue
		}
		if _, isAxis := axes[key]; isAxis {
			continue
		}
		visible = append(visible, key)
	}
	return visible, nil
}

// GetHistoryKeyMaxSteps 按图表实际显示的横坐标口径，返回每个 key 的最大 step。
// 普通 key 取 COALESCE(x_step, step)；命中自定义横轴的 key 取同一内部 step 上横轴指标的最大值。
// 这样前端选固定稀释规则时就不会把 run 级 MaxStepSort / historyLineCount 当成某张图的总步数。
func (db *DB) GetHistoryKeyMaxSteps(runID string, filterKeys []string) (map[string]float64, error) {
	out := map[string]float64{}
	if len(filterKeys) == 0 {
		return out, nil
	}
	rules, err := db.metricRulesForRun(runID)
	if err != nil {
		return nil, err
	}
	plain := make([]string, 0, len(filterKeys))
	axisKeys := map[string][]string{}
	axisOrder := make([]string, 0, 1)
	seen := map[string]struct{}{}
	for _, key := range filterKeys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		if rules.hidden(key) {
			continue
		}
		axis, custom := rules.stepMetric(key)
		if !custom {
			plain = append(plain, key)
			continue
		}
		if _, ok := axisKeys[axis]; !ok {
			axisOrder = append(axisOrder, axis)
		}
		axisKeys[axis] = append(axisKeys[axis], key)
	}
	if len(plain) > 0 {
		maxes, err := db.maxScalarXByKeys(runID, plain)
		if err != nil {
			return nil, err
		}
		for key, value := range maxes {
			out[key] = value
		}
	}
	for _, axis := range axisOrder {
		maxes, err := db.maxAxisXByKeys(runID, axis, axisKeys[axis])
		if err != nil {
			return nil, err
		}
		for key, value := range maxes {
			out[key] = value
		}
	}
	return out, nil
}

func (db *DB) maxScalarXByKeys(runID string, keys []string) (map[string]float64, error) {
	out := map[string]float64{}
	if len(keys) == 0 {
		return out, nil
	}
	query := sqlIn(db.SQL(SQLMaxScalarXByRunKeys), "{in}", len(keys))
	args := make([]any, 0, len(keys)+1)
	args = append(args, runID)
	for _, key := range keys {
		args = append(args, key)
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var value float64
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, rows.Err()
}

func (db *DB) maxAxisXByKeys(runID, axis string, keys []string) (map[string]float64, error) {
	out := map[string]float64{}
	if axis == "" || len(keys) == 0 {
		return out, nil
	}
	query := sqlIn(db.SQL(SQLMaxAxisXByRunKeys), "{in}", len(keys))
	args := make([]any, 0, len(keys)+2)
	args = append(args, axis, runID)
	for _, key := range keys {
		args = append(args, key)
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var value float64
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, rows.Err()
}

// isSQLiteBusy 同时识别 SQLite 锁和 MySQL 的死锁、锁等待超时。
// isSQLiteBusy reports SQLite locks and MySQL deadlock or lock-wait timeout.
func isSQLiteBusy(err error) bool {
	// Agent: MySQL 1213/1205 与 SQLITE_BUSY 一样走回退查询。
	return isBusyLock(err)
}

func (db *DB) ensureRunSteps(runID string) error {
	var historyLineCount int
	if err := db.QueryRow(db.SQL(SQLSelectHistoryLineCount), runID).Scan(&historyLineCount); err != nil {
		return err
	}

	var stepCount int
	if err := db.QueryRow(db.SQL(SQLCountRunSteps), runID).Scan(&stepCount); err != nil {
		return err
	}
	if stepCount > 0 || historyLineCount == 0 {
		return nil
	}

	if _, err := db.Exec(db.SQL(SQLBackfillRunSteps), runID); err != nil {
		if isSQLiteBusy(err) {
			return err
		}
		return fmt.Errorf("backfill run_steps: %w", err)
	}

	var count int
	if err := db.QueryRow(db.SQL(SQLCountRunSteps), runID).Scan(&count); err != nil {
		return err
	}
	if _, err := db.Exec(db.SQL(SQLSetHistoryLineCount), count, runID); err != nil {
		return err
	}
	return nil
}

func (db *DB) countRunSteps(runID string, xMin, xMax *float64) (int, error) {
	if err := db.ensureRunSteps(runID); err != nil {
		if !isSQLiteBusy(err) {
			return 0, err
		}
		query := db.SQL(SQLCountDistinctSteps)
		args := []interface{}{runID}
		if xMin != nil {
			query += " AND step >= ?"
			args = append(args, int(*xMin))
		}
		if xMax != nil {
			query += " AND step <= ?"
			args = append(args, int(*xMax))
		}
		var count int
		if err := db.QueryRow(query, args...).Scan(&count); err != nil {
			return 0, err
		}
		return count, nil
	}
	if xMin == nil && xMax == nil {
		var count int
		if err := db.QueryRow(db.SQL(SQLSelectHistoryLineCount), runID).Scan(&count); err != nil {
			return 0, err
		}
		return count, nil
	}

	query := db.SQL(SQLCountRunSteps)
	args := []interface{}{runID}
	if xMin != nil {
		query += " AND step >= ?"
		args = append(args, int(*xMin))
	}
	if xMax != nil {
		query += " AND step <= ?"
		args = append(args, int(*xMax))
	}
	var count int
	if err := db.QueryRow(query, args...).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

type ScalarPoint struct {
	Key   string   `json:"k"`
	Step  float64  `json:"s"`
	Value float64  `json:"v"`
	Min   *float64 `json:"min,omitempty"`
	Max   *float64 `json:"max,omitempty"`
	Index int      `json:"i"`
}

// StreamHistoryScalars 按 run 流出标量。有 define_metric 时，自定义横轴的 s 换成横轴指标的值。
// StreamHistoryScalars streams scalars for one run. With define_metric, a custom axis replaces s with that metric's value.
func (db *DB) StreamHistoryScalars(runID string, maxPoints int, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	return db.streamHistoryScalars(runID, maxPoints, sampleProfiles{}, filterKeys, xMin, xMax, emit)
}

// StreamHistoryScalarsSampled 根据图表总步数（最长线最大 step，或框选后的选区总步数）
// 选定一套固定稀释步长，整张图所有 run 统一使用同一 stride，不按 x 位置切换比例。
// sampleMaxStep 为 0 或未超过 maxPoints 时退回逐 key 抽样。
// StreamHistoryScalarsSampled selects one fixed dilution stride from the visible total steps
// and shares it across every run and every x in the chart.
// A zero sampleMaxStep, or one within maxPoints, falls back to per-key sampling.
func (db *DB) StreamHistoryScalarsSampled(runID string, maxPoints int, sampleMaxStep float64, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	profiles := sampleProfiles{fallback: sampleProfileForRange(sampleMaxStep, maxPoints, xMin, xMax)}
	return db.streamHistoryScalars(runID, maxPoints, profiles, filterKeys, xMin, xMax, emit)
}

// StreamHistoryScalarsSampledByKey 按每个 key 自己的图表显示总步数选择固定稀释步长；
// 没有出现在 keyMaxSteps 里的 key 回退到 sampleMaxStep，保持对旧调用方的兼容。
func (db *DB) StreamHistoryScalarsSampledByKey(runID string, maxPoints int, sampleMaxStep float64, keyMaxSteps map[string]float64, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	profiles := sampleProfilesForKeys(maxPoints, sampleMaxStep, keyMaxSteps, xMin, xMax)
	return db.streamHistoryScalars(runID, maxPoints, profiles, filterKeys, xMin, xMax, emit)
}

// sampleProfiles 保存一份兜底规则和按 key 覆盖的规则；整张图的所有线仍由同一个 key 的最大步数决定。
type sampleProfiles struct {
	fallback *sampleProfile
	byKey    map[string]*sampleProfile
}

func (p sampleProfiles) forKey(key string) *sampleProfile {
	if p.byKey != nil {
		if profile, ok := p.byKey[key]; ok {
			return profile
		}
	}
	return p.fallback
}

func sampleProfilesForKeys(maxPoints int, sampleMaxStep float64, keyMaxSteps map[string]float64, xMin, xMax *float64) sampleProfiles {
	profiles := sampleProfiles{fallback: sampleProfileForRange(sampleMaxStep, maxPoints, xMin, xMax)}
	if len(keyMaxSteps) == 0 {
		return profiles
	}
	profiles.byKey = make(map[string]*sampleProfile, len(keyMaxSteps))
	for key, maxStep := range keyMaxSteps {
		if key == "" {
			continue
		}
		profiles.byKey[key] = sampleProfileForRange(maxStep, maxPoints, xMin, xMax)
	}
	return profiles
}

// sampleProfileForRange 为当前可见范围生成唯一一套采样规则：未缩放时总步数取图表最大 step、从 0 起；
// 缩放到 [xMin, xMax] 时总步数取区间宽度、从 xMin 起（单边缺省时另一端沿用整图边界）。
// sampleProfileForRange builds one sampling rule for the visible range: unzoomed uses the chart max step
// starting at 0; a zoomed [xMin, xMax] uses the range width starting at xMin.
func sampleProfileForRange(maxStep float64, maxPoints int, xMin, xMax *float64) *sampleProfile {
	profile := newSampleProfile(maxStep, maxPoints)
	if profile == nil {
		return nil
	}
	low, hasLow := finiteBound(xMin)
	high, hasHigh := finiteBound(xMax)
	if !hasLow && !hasHigh {
		return profile
	}
	start := 0.0
	if hasLow {
		start = low
	}
	end := maxStep
	if hasHigh {
		end = high
	}
	span := end - start
	if !(span > 0) {
		return profile
	}
	return buildSampleProfile(span, maxPoints, start)
}

// finiteBound 返回有限的边界值；nil、NaN、Inf 视为未设置。
// finiteBound reports a finite bound; nil, NaN and Inf are treated as unset.
func finiteBound(p *float64) (float64, bool) {
	if p == nil || math.IsNaN(*p) || math.IsInf(*p, 0) {
		return 0, false
	}
	return *p, true
}

func (db *DB) streamHistoryScalars(runID string, maxPoints int, profiles sampleProfiles, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	if len(filterKeys) == 0 {
		return nil
	}
	// Agent: 老库可能没有 run_steps，读图表前补一次；忙时沿用下面的实时查询。
	if err := db.ensureRunSteps(runID); err != nil && !isSQLiteBusy(err) {
		return err
	}
	// Agent: 没有 m 的 run 继续用内部 step；超过 maxPoints 时按 key 抽样真实行。
	rules, err := db.metricRulesForRun(runID)
	if err != nil {
		return err
	}
	if rules.empty() {
		return db.streamHistoryScalarsStored(runID, maxPoints, profiles, filterKeys, xMin, xMax, emit)
	}
	return db.streamHistoryScalarsAxis(runID, rules, maxPoints, profiles, filterKeys, xMin, xMax, emit)
}

// streamHistoryScalarsStored 按库里的 x_step/step 流出标量；超过 maxPoints 时等距抽样真实行。
// streamHistoryScalarsStored streams stored scalars; beyond maxPoints it samples real rows evenly.
func (db *DB) streamHistoryScalarsStored(runID string, maxPoints int, profiles sampleProfiles, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	for _, key := range filterKeys {
		if err := db.streamKeyScalars(runID, key, maxPoints, profiles.forKey(key), xMin, xMax, emit); err != nil {
			return err
		}
	}
	return nil
}

// sampleStride 返回抽样步长：保留首尾行时，输出行数不超过 maxPoints。
// sampleStride returns the stride that keeps first and last rows within maxPoints.
func sampleStride(total, maxPoints int) int {
	if maxPoints <= 0 || total <= maxPoints {
		return 1
	}
	if maxPoints == 1 {
		return total
	}
	stride := (total - 1 + maxPoints - 2) / (maxPoints - 1)
	if stride < 1 {
		stride = 1
	}
	return stride
}

// samplePoint 决定第 index 行是否输出：首行、末行和等距的中间行。
// samplePoint reports whether row index is emitted: first, last, and evenly spaced middle rows.
func samplePoint(index, total, stride int) bool {
	if stride <= 1 {
		return true
	}
	return index == 0 || index == total-1 || index%stride == 0
}

// 四套固定稀释规则的步数边界：0-1000、1000-2000、2000-3000、3000+，按总步数选择其中一套并整图统一使用。
const (
	sampleBandWidth = 1000.0
	sampleTailStart = 3000.0
)

// sampleBand 是一段横坐标及其抽样步长。按总步数选定后整图只有一段、所有 run 共用同一 stride。
// sampleBand is one x range and its stride. After selecting by total steps the chart has one band shared by every run.
type sampleBand struct {
	start  float64
	stride int
}

// sampleProfile 是按总步数选出的固定稀释规则，整张图统一使用同一个 stride，不按 x 位置切段。
// sampleProfile is one fixed dilution rule selected by total steps and applied uniformly across the chart.
type sampleProfile struct {
	bands []sampleBand
}

// newSampleProfile 根据总步数 maxStep 落在 0-1000、1000-2000、2000-3000、3000+ 哪一档，
// 选择该档的固定稀释步长并整图统一使用。图表总步数没有超过 maxPoints 时不抽样。
// newSampleProfile selects one fixed stride for the whole chart from the total max step band.
// A chart whose total steps do not exceed maxPoints is not sampled.
func newSampleProfile(maxStep float64, maxPoints int) *sampleProfile {
	// maxPoints 小于 8 时无法分桶，退回逐 key 抽样。
	if maxPoints < 8 || math.IsNaN(maxStep) || math.IsInf(maxStep, 0) || maxStep <= float64(maxPoints) {
		return nil
	}
	return buildSampleProfile(maxStep, maxPoints, 0)
}

// buildSampleProfile 以 span 作为可见总步数、start 作为可见起点，按总步数落入的档位
// 选出唯一 stride，整段统一使用（0-1000、1000-2000、2000-3000、3000+ 对应原四档预算）。
// buildSampleProfile picks one stride from the total span's band and applies it to the whole visible range.
func buildSampleProfile(span float64, maxPoints int, start float64) *sampleProfile {
	if maxPoints < 8 || math.IsNaN(span) || math.IsInf(span, 0) || span <= 0 {
		return nil
	}
	return &sampleProfile{bands: []sampleBand{{
		start:  start,
		stride: sampleStrideForSpan(span, maxPoints),
	}}}
}

// sampleStrideForSpan 按总步数 span 所在档位返回固定稀释步长；档位内所有 x 共用同一 stride。
// sampleStrideForSpan returns the fixed stride for the band containing total steps span.
func sampleStrideForSpan(span float64, maxPoints int) int {
	budgets := []int{
		maxPoints / 2,
		maxPoints / 4,
		maxPoints / 8,
	}
	budgets = append(budgets, maxPoints-budgets[0]-budgets[1]-budgets[2])
	switch {
	case span <= sampleBandWidth:
		return bandStride(sampleBandWidth, budgets[0])
	case span <= sampleBandWidth*2:
		return bandStride(sampleBandWidth, budgets[1])
	case span <= sampleTailStart:
		return bandStride(sampleBandWidth, budgets[2])
	default:
		tailWidth := span - sampleTailStart
		if tailWidth < sampleBandWidth {
			tailWidth = sampleBandWidth
		}
		return bandStride(tailWidth, budgets[3])
	}
}

// bandStride 返回一段内每个 bucket 的宽度；预算为 0 时返回 0，表示这一段不输出点。
// bandStride returns the bucket width for one band. A zero budget returns 0, meaning no points.
func bandStride(width float64, budget int) int {
	if budget <= 0 {
		return 0
	}
	stride := int(math.Ceil(width / float64(budget)))
	if stride < 1 {
		return 1
	}
	return stride
}

// sampleCursor 是一条曲线上的 bucket 状态，保证每个 bucket 只输出第一条真实行。
// sampleCursor tracks one series so each bucket emits its first real row.
type sampleCursor struct {
	profile *sampleProfile
	band    int
	bucket  int64
	active  bool
}

// cursor 为一条曲线创建独立状态；profile 为空时不做抽样。
// cursor creates per-series state. A nil profile means no sampling.
func (p *sampleProfile) cursor() *sampleCursor {
	if p == nil {
		return nil
	}
	return &sampleCursor{profile: p, band: -1}
}

// keep 判断这一行所在 bucket 是否还没输出过。整图只有一段，bucket 从可见起点按同一 stride 划分。
// keep reports whether this row's bucket has not been emitted yet. The whole chart uses one stride from the visible start.
func (c *sampleCursor) keep(x float64) bool {
	if c == nil || c.profile == nil {
		return true
	}
	if math.IsNaN(x) {
		return false
	}
	band := c.profile.bandFor(x)
	if band < 0 {
		return true
	}
	b := c.profile.bands[band]
	if b.stride <= 0 {
		return false
	}
	bucket := int64(math.Floor((x - b.start) / float64(b.stride)))
	if !c.active || c.band != band || c.bucket != bucket {
		c.active = true
		c.band = band
		c.bucket = bucket
		return true
	}
	return false
}

// bandFor 返回 x 所属的段。整图统一规则只有一段，低于起点或超过起点的值都使用这同一段。
// bandFor returns the band for x. The uniform profile has a single band for all x.
func (p *sampleProfile) bandFor(x float64) int {
	for i := len(p.bands) - 1; i >= 0; i-- {
		if x >= p.bands[i].start {
			return i
		}
	}
	return 0
}

func (db *DB) streamKeyScalars(runID, key string, maxPoints int, profile *sampleProfile, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	args := []interface{}{runID, key}
	stepFilter := ""
	// step 是内部整型行号，COALESCE(x_step, step) 才是图表显示的横坐标。
	// 先用 step 的取整范围走索引，再按显示横坐标精确过滤，避免小数边界多出窗口外的点。
	if low, ok := finiteBound(xMin); ok {
		stepFilter += " AND step >= ? AND COALESCE(x_step, step) >= ?"
		args = append(args, int(math.Floor(low)), low)
	}
	if high, ok := finiteBound(xMax); ok {
		stepFilter += " AND step <= ? AND COALESCE(x_step, step) <= ?"
		args = append(args, int(math.Ceil(high)), high)
	}

	cursor := profile.cursor()
	total := 0
	stride := 1
	if cursor == nil && maxPoints > 0 {
		if err := db.QueryRow(fmt.Sprintf(db.SQL(SQLCountScalarsByKey), stepFilter), args...).Scan(&total); err != nil {
			return err
		}
		stride = sampleStride(total, maxPoints)
	}

	// Agent: 按编号取语句，再填入 step 过滤；抽样只跳读，返回的 s/v/i 都是库里的原始行。
	query := fmt.Sprintf(db.SQL(SQLSelectScalarsByKey), stepFilter)
	rows, err := db.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	index := 0
	for rows.Next() {
		var x, value float64
		var step int
		if err := rows.Scan(&x, &value, &step); err != nil {
			return err
		}
		point := ScalarPoint{Key: key, Step: x, Value: value, Index: step}
		if cursor != nil {
			// Agent: 每个 bucket 只留第一条真实行；不额外补发末点，保证按固定 stride 等间隔。
			if cursor.keep(x) {
				if err := emit(point); err != nil {
					return err
				}
			}
		} else if samplePoint(index, total, stride) {
			if err := emit(point); err != nil {
				return err
			}
		}
		index++
	}
	return rows.Err()
}

// streamHistoryScalarsAxis 对命中自定义横轴的指标替换 s，其余指标仍走原来的内部 step。
// streamHistoryScalarsAxis replaces s for metrics that use a custom axis. Other metrics keep the internal step.
func (db *DB) streamHistoryScalarsAxis(runID string, rules metricRules, maxPoints int, profiles sampleProfiles, filterKeys []string, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	boundsCache := map[string]axisStepBounds{}
	for _, key := range filterKeys {
		// Agent: hidden 的指标不进入三个画图接口。
		if rules.hidden(key) {
			continue
		}
		profile := profiles.forKey(key)
		axis, custom := rules.stepMetric(key)
		if !custom {
			if err := db.streamKeyScalars(runID, key, maxPoints, profile, xMin, xMax, emit); err != nil {
				return err
			}
			continue
		}
		bounds, ok := boundsCache[axis]
		if !ok {
			var err error
			bounds, err = db.axisStepBounds(runID, axis, xMin, xMax)
			if err != nil {
				return err
			}
			boundsCache[axis] = bounds
		}
		if !bounds.ok {
			continue
		}
		if err := db.streamKeyOnAxis(runID, key, axis, bounds, maxPoints, profile, xMin, xMax, emit); err != nil {
			return err
		}
	}
	return nil
}

// streamKeyOnAxis 用横轴指标在同一内部 step 上的值作为 s；超过 maxPoints 时等距抽样真实行。
// streamKeyOnAxis uses the axis metric at the same internal step as s; beyond maxPoints it samples real rows evenly.
func (db *DB) streamKeyOnAxis(runID, key, axis string, bounds axisStepBounds, maxPoints int, profile *sampleProfile, xMin, xMax *float64, emit func(ScalarPoint) error) error {
	args := []interface{}{axis, runID, key, bounds.lo, bounds.hi}
	cursor := profile.cursor()
	total := 0
	stride := 1
	if cursor == nil && maxPoints > 0 {
		if err := db.QueryRow(db.SQL(SQLCountScalarsOnAxis), args...).Scan(&total); err != nil {
			return err
		}
		stride = sampleStride(total, maxPoints)
	}

	rows, err := db.Query(db.SQL(SQLSelectScalarsOnAxis), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	index := 0
	for rows.Next() {
		var axisValue, value float64
		var step int
		if err := rows.Scan(&axisValue, &value, &step); err != nil {
			return err
		}
		point := ScalarPoint{Key: key, Step: axisValue, Value: value, Index: step}
		keep := false
		if cursor != nil {
			keep = cursor.keep(axisValue)
		} else {
			keep = samplePoint(index, total, stride)
		}
		index++
		// Agent: 这一行没有横轴值，或者值不在页面传来的闭区间里，就不返回。
		if !keepAxisValue(axisValue, xMin, xMax) {
			continue
		}
		if keep {
			if err := emit(point); err != nil {
				return err
			}
		}
	}
	return rows.Err()
}

type ProjectScalarPoint struct {
	RunID   string   `json:"r"`
	RunName string   `json:"n"`
	Key     string   `json:"k"`
	Step    float64  `json:"s"`
	Value   float64  `json:"v"`
	Min     *float64 `json:"min,omitempty"`
	Max     *float64 `json:"max,omitempty"`
	Index   int      `json:"i"`
}

func (db *DB) StreamProjectHistoryScalars(projectID string, maxPoints int, emit func(ProjectScalarPoint) error) error {
	type runInfo struct {
		id   string
		name string
	}
	infoRows, err := db.Query(db.SQL(SQLSelectProjectRuns), projectID)
	if err != nil {
		return err
	}
	var runs []runInfo
	for infoRows.Next() {
		var ri runInfo
		if err := infoRows.Scan(&ri.id, &ri.name); err != nil {
			infoRows.Close()
			return err
		}
		runs = append(runs, ri)
	}
	infoRows.Close()

	needsBucket := false
	bucketSize := 1
	if maxPoints > 0 {
		var maxRunRows int
		db.QueryRow(db.SQL(SQLMaxHistoryLineCount), projectID).Scan(&maxRunRows)
		if maxRunRows > maxPoints {
			needsBucket = true
			bucketSize = maxRunRows / maxPoints
		}
	}

	for _, ri := range runs {
		// Agent: 有 define_metric 的 run 按自己的横轴换 s，不借用别的 run 的配置。
		rules, err := db.metricRulesForRun(ri.id)
		if err != nil {
			return err
		}
		if !rules.empty() {
			keys, err := db.GetHistoryKeys(ri.id)
			if err != nil {
				return err
			}
			err = db.StreamHistoryScalars(ri.id, maxPoints, keys, nil, nil, func(p ScalarPoint) error {
				return emit(ProjectScalarPoint{
					RunID: ri.id, RunName: ri.name, Key: p.Key, Step: p.Step, Value: p.Value,
					Min: p.Min, Max: p.Max, Index: p.Index,
				})
			})
			if err != nil {
				return err
			}
			continue
		}
		if !needsBucket {
			rows, err := db.Query(db.SQL(SQLSelectScalarsByRun), ri.id)
			if err != nil {
				return err
			}
			for rows.Next() {
				var key string
				var x, value float64
				var step int
				if err := rows.Scan(&key, &x, &value, &step); err != nil {
					rows.Close()
					return err
				}
				if err := emit(ProjectScalarPoint{RunID: ri.id, RunName: ri.name, Key: key, Step: x, Value: value, Index: step}); err != nil {
					rows.Close()
					return err
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
		} else {
			rows, err := db.Query(db.SQLProjectScalarsBucket(bucketSize), ri.id)
			if err != nil {
				return err
			}
			for rows.Next() {
				var key string
				var x, avg, mn, mx float64
				if err := rows.Scan(&key, &x, &avg, &mn, &mx); err != nil {
					rows.Close()
					return err
				}
				mnCopy, mxCopy := mn, mx
				if err := emit(ProjectScalarPoint{RunID: ri.id, RunName: ri.name, Key: key, Step: x, Value: avg, Min: &mnCopy, Max: &mxCopy, Index: int(x)}); err != nil {
					rows.Close()
					return err
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
		}
	}
	return nil
}

type HistogramPoint struct {
	Key    string    `json:"k"`
	Step   float64   `json:"s"`
	Bins   []float64 `json:"b"`
	Values []float64 `json:"v"`
}

// StreamHistoryHistograms 流出直方图。自定义横轴的 s 换成横轴指标的值，没有该值的点不返回。
// StreamHistoryHistograms streams histograms. A custom axis replaces s, and points with no axis value are omitted.
func (db *DB) StreamHistoryHistograms(runID string, emit func(HistogramPoint) error) error {
	rules, err := db.metricRulesForRun(runID)
	if err != nil {
		return err
	}
	axisValues := map[string]map[int]float64{}
	rows, err := db.Query(db.SQL(SQLSelectHistogramsByRun), runID)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var step int
		var key, binsStr, valsStr string
		var xStep *float64
		if err := rows.Scan(&step, &key, &xStep, &binsStr, &valsStr); err != nil {
			return err
		}
		// Agent: hidden 的直方图不返回。没有自定义横轴时仍用原来的 x_step。
		if rules.hidden(key) {
			continue
		}
		x := float64(step)
		if xStep != nil {
			x = *xStep
		}
		if axis, custom := rules.stepMetric(key); custom {
			values, ok := axisValues[axis]
			if !ok {
				loaded, err := db.loadAxisValues(runID, axis, axisStepBounds{})
				if err != nil {
					return err
				}
				axisValues[axis] = loaded
				values = loaded
			}
			axisValue, ok := values[step]
			if !ok {
				continue
			}
			x = axisValue
		}
		var bins, vals []float64
		if json.Unmarshal([]byte(binsStr), &bins) != nil {
			continue
		}
		if json.Unmarshal([]byte(valsStr), &vals) != nil {
			continue
		}
		if err := emit(HistogramPoint{Key: key, Step: x, Bins: bins, Values: vals}); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (db *DB) UpdateRunSummary(runID string, summary json.RawMessage) error {
	_, err := db.Exec(db.SQL(SQLUpdateRunSummary), string(summary), runID)
	return err
}

func (db *DB) InsertSystemEvent(runID string, lineNum int, data json.RawMessage) error {
	db.InsertSystemEventBatch(runID, []struct {
		LineNum int
		Data    json.RawMessage
	}{{LineNum: lineNum, Data: data}})
	return nil
}

func (db *DB) InsertSystemEventBatch(runID string, rows []struct {
	LineNum int
	Data    json.RawMessage
}) error {
	if len(rows) == 0 {
		return nil
	}
	entry := walEntry{RunID: runID}
	for _, r := range rows {
		entry.Events = append(entry.Events, walEventRow{LineNum: r.LineNum, Data: r.Data})
	}
	return db.wal.Append(entry)
}

func (db *DB) InsertConsoleLog(runID string, lineNum int, line, stream string) error {
	db.InsertConsoleLogBatch(runID, []struct {
		LineNum int
		Line    string
	}{{LineNum: lineNum, Line: line}})
	return nil
}

func (db *DB) InsertConsoleLogBatch(runID string, rows []struct {
	LineNum int
	Line    string
}) error {
	if len(rows) == 0 {
		return nil
	}
	entry := walEntry{RunID: runID}
	for _, r := range rows {
		entry.Logs = append(entry.Logs, walLogRow{LineNum: r.LineNum, Line: r.Line})
	}
	return db.wal.Append(entry)
}

func (db *DB) GetConsoleLogs(runID string) ([]string, error) {
	rows, err := db.Query(db.SQL(SQLSelectConsoleLines), runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, err
		}
		lines = append(lines, line)
	}
	return lines, nil
}
