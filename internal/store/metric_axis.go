package store

import (
	"database/sql"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
)

// metricRule 是一条已经解析好的 define_metric。
// metricRule is one parsed define_metric rule.
type metricRule struct {
	stepMetric string
	hidden     bool
	hasStep    bool
}

// metricRules 保存一个 run 的 define_metric。精确名优先于通配。
// metricRules holds one run's define_metric rules. Exact names beat globs.
type metricRules struct {
	exact map[string]metricRule
	globs []globRule
}

// globRule 是一条以 * 结尾的通配。prefix 不含末尾的 *。
// globRule is a suffix glob. prefix does not include the trailing *.
type globRule struct {
	prefix     string
	stepMetric string
	hidden     bool
	hasStep    bool
}

// empty 表示配置里没有可用的 define_metric。
// empty reports that the run config has no usable define_metric rules.
func (r metricRules) empty() bool {
	return len(r.exact) == 0 && len(r.globs) == 0
}

// match 按 wandb 的顺序选规则：精确名优先，其后更长的前缀优先，最后才是 *。
// match selects a rule the way wandb does: exact name, then the longest prefix, then *.
func (r metricRules) match(name string) (metricRule, bool) {
	if def, ok := r.exact[name]; ok {
		return def, true
	}
	// Agent: globs 已按前缀长度从长到短排好，第一个命中的就是赢家。
	for _, g := range r.globs {
		if strings.HasPrefix(name, g.prefix) {
			return metricRule{stepMetric: g.stepMetric, hidden: g.hidden, hasStep: g.hasStep}, true
		}
	}
	return metricRule{}, false
}

// stepMetric 返回这条曲线的自定义横轴名。精确名没有 step_metric 时不继承通配。
// stepMetric returns the custom x-axis metric. An exact rule with no step_metric does not inherit a glob.
func (r metricRules) stepMetric(name string) (string, bool) {
	def, ok := r.match(name)
	if !ok || !def.hasStep || def.stepMetric == "" {
		return "", false
	}
	return def.stepMetric, true
}

// hidden 表示官方自动图表不画这条指标。它的数值仍可以给别的曲线当横轴。
// hidden reports that automatic charts omit this metric. Its values can still be another series' x-axis.
func (r metricRules) hidden(name string) bool {
	def, ok := r.match(name)
	return ok && def.hidden
}

// metricRulesForRun 从 run 配置读取 define_metric。没有配置或解析不了时按没有规则处理。
// metricRulesForRun reads define_metric from the run config. A missing or unreadable config means no rules.
func (db *DB) metricRulesForRun(runID string) (metricRules, error) {
	run, err := db.GetRun(runID)
	// Agent: run 不存在时按没有规则处理，键列表和图表仍返回空结果，不把 ErrNoRows 变成查询失败。
	if err == sql.ErrNoRows {
		return metricRules{}, nil
	}
	if err != nil {
		return metricRules{}, err
	}
	return parseMetricRules(run.Config), nil
}

// parseMetricRules 解析 _wandb.value.m。键是 protobuf 字段号。
// parseMetricRules reads _wandb.value.m. Keys are protobuf field numbers.
func parseMetricRules(config json.RawMessage) metricRules {
	items := metricRecords(config)
	if len(items) == 0 {
		return metricRules{}
	}
	raw := make([]parsedMetric, len(items))
	names := make([]string, len(items))
	for i, item := range items {
		raw[i] = parseMetricRecord(item)
		names[i] = raw[i].name
	}
	rules := metricRules{exact: map[string]metricRule{}}
	for _, rec := range raw {
		step := rec.stepName
		if rec.hasIndex {
			// Agent: step_metric_index 是 1 起始的列表下标，字段 4 在这种记录里不再出现。
			idx := rec.stepIndex - 1
			if idx >= 0 && idx < len(names) {
				step = names[idx]
			} else {
				step = ""
			}
		}
		def := metricRule{stepMetric: step, hidden: rec.hidden, hasStep: rec.hasIndex || rec.stepName != ""}
		if rec.glob != "" {
			if !strings.HasSuffix(rec.glob, "*") {
				continue
			}
			rules.globs = append(rules.globs, globRule{
				prefix:     strings.TrimSuffix(rec.glob, "*"),
				stepMetric: def.stepMetric,
				hidden:     def.hidden,
				hasStep:    def.hasStep,
			})
			continue
		}
		if rec.name != "" {
			rules.exact[rec.name] = def
		}
	}
	// Agent: 等长前缀不会同时命中同一个名字，稳定排序只为了 * 落在最后。
	sort.SliceStable(rules.globs, func(i, j int) bool {
		return len(rules.globs[i].prefix) > len(rules.globs[j].prefix)
	})
	return rules
}

type parsedMetric struct {
	name      string
	glob      string
	stepName  string
	stepIndex int
	hasIndex  bool
	hidden    bool
}

// metricRecords 取出 _wandb.value.m。value 外面还有一层 desc/value 包装。
// metricRecords returns _wandb.value.m. Each config entry is wrapped as desc/value.
func metricRecords(config json.RawMessage) []map[string]json.RawMessage {
	if len(config) == 0 {
		return nil
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(config, &root) != nil {
		return nil
	}
	wandbRaw, ok := root["_wandb"]
	if !ok {
		return nil
	}
	var wandb map[string]json.RawMessage
	if json.Unmarshal(unwrapConfigValue(wandbRaw), &wandb) != nil {
		return nil
	}
	mRaw, ok := wandb["m"]
	if !ok {
		return nil
	}
	var items []json.RawMessage
	if json.Unmarshal(mRaw, &items) != nil {
		return nil
	}
	out := make([]map[string]json.RawMessage, 0, len(items))
	for _, item := range items {
		var rec map[string]json.RawMessage
		if json.Unmarshal(item, &rec) != nil {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// unwrapConfigValue 去掉 wandb 配置项外面的 {"value": ...}。
// unwrapConfigValue removes the {"value": ...} wrapper around a wandb config entry.
func unwrapConfigValue(raw json.RawMessage) json.RawMessage {
	var wrapped struct {
		Value json.RawMessage `json:"value"`
	}
	if json.Unmarshal(raw, &wrapped) == nil && len(wrapped.Value) > 0 && string(wrapped.Value) != "null" {
		return wrapped.Value
	}
	return raw
}

// parseMetricRecord 认字段号 1、2、4、5、6。options 既可能是为真的字段号列表，也可能是对象。
// parseMetricRecord reads field numbers 1, 2, 4, 5 and 6. options may be a list of true field numbers or an object.
func parseMetricRecord(item map[string]json.RawMessage) parsedMetric {
	var rec parsedMetric
	if raw, ok := item["1"]; ok {
		rec.name, _ = jsonString(raw)
	}
	if raw, ok := item["2"]; ok {
		rec.glob, _ = jsonString(raw)
	}
	if raw, ok := item["4"]; ok {
		rec.stepName, _ = jsonString(raw)
	}
	if raw, ok := item["5"]; ok {
		if n, ok := jsonInt(raw); ok {
			rec.stepIndex = n
			rec.hasIndex = true
		}
	}
	if raw, ok := item["6"]; ok {
		// Agent: protobuf 把布尔选项编成值为真的字段号。2 是 hidden。
		rec.hidden = optionField(raw, 2)
	}
	return rec
}

// jsonString 读取 JSON 字符串。
// jsonString reads a JSON string.
func jsonString(raw json.RawMessage) (string, bool) {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

// jsonInt 读取 JSON 整数。数字经常以 float64 形式出现。
// jsonInt reads a JSON integer. Numbers often arrive as float64.
func jsonInt(raw json.RawMessage) (int, bool) {
	var n int
	if json.Unmarshal(raw, &n) == nil {
		return n, true
	}
	var f float64
	if json.Unmarshal(raw, &f) != nil {
		return 0, false
	}
	return int(f), true
}

// optionField 判断 options 里某个字段号是否为真。
// optionField reports whether an options field number is set.
func optionField(raw json.RawMessage, field int) bool {
	var list []json.RawMessage
	if json.Unmarshal(raw, &list) == nil && len(list) > 0 {
		for _, item := range list {
			n, ok := jsonInt(item)
			if ok && n == field {
				return true
			}
		}
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return false
	}
	v, ok := obj[strconv.Itoa(field)]
	if !ok {
		return false
	}
	var b bool
	if json.Unmarshal(v, &b) == nil {
		return b
	}
	n, ok := jsonInt(v)
	return ok && n != 0
}

// axisStepBounds 是横轴值落在闭区间里的内部 step 范围。
// axisStepBounds is the internal step span whose axis values lie in the closed display range.
type axisStepBounds struct {
	lo int
	hi int
	ok bool
}

// axisStepBounds 用主键上的二分查找把页面传来的横坐标收成 step 闭区间。横轴按内部 step 单调增加。
// axisStepBounds binary-searches the primary key and turns the displayed x range into a closed step span. The axis increases with the internal step.
func (db *DB) axisStepBounds(runID, axis string, xMin, xMax *float64) (axisStepBounds, error) {
	var minNS, maxNS sql.NullInt64
	if err := db.QueryRow(db.SQL(SQLSelectAxisStepBounds), runID, axis).Scan(&minNS, &maxNS); err != nil {
		return axisStepBounds{}, err
	}
	if !minNS.Valid || !maxNS.Valid {
		return axisStepBounds{}, nil
	}
	minStep := int(minNS.Int64)
	maxStep := int(maxNS.Int64)
	lo := minStep
	hi := maxStep
	if xMin != nil {
		step, ok, err := db.firstAxisStep(runID, axis, minStep, maxStep, *xMin, true)
		if err != nil {
			return axisStepBounds{}, err
		}
		if !ok {
			return axisStepBounds{}, nil
		}
		lo = step
	}
	if xMax != nil {
		step, ok, err := db.firstAxisStep(runID, axis, minStep, maxStep, *xMax, false)
		if err != nil {
			return axisStepBounds{}, err
		}
		if !ok {
			return axisStepBounds{}, nil
		}
		hi = step
	}
	if lo > hi {
		return axisStepBounds{}, nil
	}
	return axisStepBounds{lo: lo, hi: hi, ok: true}, nil
}

// firstAxisStep 在主键上二分。atLeast 为真时找第一个值不小于 target 的 step，否则找最后一个值不大于 target 的 step。
// firstAxisStep binary-searches the primary key. atLeast finds the first step whose value is >= target; otherwise the last step whose value is <= target.
func (db *DB) firstAxisStep(runID, axis string, minStep, maxStep int, target float64, atLeast bool) (int, bool, error) {
	lo := minStep
	hi := maxStep
	ans := 0
	found := false
	for lo <= hi {
		mid := lo + (hi-lo)/2
		var step int
		var value float64
		err := db.QueryRow(db.SQL(SQLSelectAxisStepProbe), runID, axis, mid).Scan(&step, &value)
		if err == sql.ErrNoRows {
			hi = mid - 1
			continue
		}
		if err != nil {
			return 0, false, err
		}
		// Agent: 稀疏 step 上，探测行可能落在当前窗口右边，这时要缩小窗口而不是停在同一行。
		if step > hi {
			hi = mid - 1
			continue
		}
		if atLeast {
			if value >= target {
				ans = step
				found = true
				hi = step - 1
			} else {
				lo = step + 1
			}
			continue
		}
		if value <= target {
			ans = step
			found = true
			lo = step + 1
		} else {
			hi = step - 1
		}
	}
	return ans, found, nil
}

// loadAxisValues 按内部 step 读出横轴指标。调用方用它替换返回点的 s，不把曲线原始点留在内存里。
// loadAxisValues reads the axis metric by internal step. Callers use it to replace s and do not retain the series rows.
func (db *DB) loadAxisValues(runID, axis string, bounds axisStepBounds) (map[int]float64, error) {
	args := []interface{}{runID, axis}
	filter := ""
	if bounds.ok {
		filter = " AND step >= ? AND step <= ?"
		args = append(args, bounds.lo, bounds.hi)
	}
	// Agent: 复用按 key 读取标量的语句，只取 value 和内部 step。
	rows, err := db.Query(fmtSprintfStep(db.SQL(SQLSelectScalarsByKey), filter), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]float64{}
	for rows.Next() {
		var x, value float64
		var step int
		if err := rows.Scan(&x, &value, &step); err != nil {
			return nil, err
		}
		out[step] = value
	}
	return out, rows.Err()
}

// fmtSprintfStep 把 step 过滤片段填进带一个 %s 的查询模板。
// fmtSprintfStep inserts a step filter into a query template that has one %s.
func fmtSprintfStep(query, filter string) string {
	return strings.Replace(query, "%s", filter, 1)
}

// axisBucket 是一个分桶里横轴值的平均。
// axisBucket is the average axis value inside one downsample bucket.
type axisBucket struct {
	avg float64
}

// loadAxisBuckets 用和曲线相同的 step 分组读横轴平均，每个请求对一条横轴只做一次。
// loadAxisBuckets reads axis averages grouped by the same step buckets as the series, once per axis per request.
func (db *DB) loadAxisBuckets(runID, axis string, bucketSize int, bounds axisStepBounds) (map[int]axisBucket, error) {
	args := []interface{}{runID, axis}
	filter := ""
	if bounds.ok {
		filter = " AND step >= ? AND step <= ?"
		args = append(args, bounds.lo, bounds.hi)
	}
	query := fmtSprintfStep(db.SQLScalarsBucketID(bucketSize), filter)
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]axisBucket{}
	for rows.Next() {
		var id int
		var avg, mn, mx float64
		if err := rows.Scan(&id, &avg, &mn, &mx); err != nil {
			return nil, err
		}
		out[id] = axisBucket{avg: avg}
	}
	return out, rows.Err()
}

// keepAxisValue 判断横轴值是否落在页面传来的闭区间里。
// keepAxisValue reports whether an axis value lies in the closed range sent by the page.
func keepAxisValue(value float64, xMin, xMax *float64) bool {
	if xMin != nil && value < *xMin {
		return false
	}
	if xMax != nil && value > *xMax {
		return false
	}
	return true
}
