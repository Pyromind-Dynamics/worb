package store

import (
	"sort"
	"strconv"
	"strings"
)

// unreplacedAxis 是没有被 define_metric 换掉的横坐标，对应 history 里的内部 step。
// unreplacedAxis is the x-axis that define_metric did not replace. It is the internal history step.
const unreplacedAxis = "_step"

// MaxStepCell 是项目页 Runs 表里一个 run 的 Max Step 格子。
// MaxStepCell is one run's Max Step cell on the project Runs table.
type MaxStepCell struct {
	Text    string
	Title   string
	Sort    string
	Missing bool
}

// RunMaxSteps 按 Q81–Q84 算出每个 run 在 Runs 表里的 Max Step。
// RunMaxSteps builds each run's Max Step cell for the Runs table.
func (db *DB) RunMaxSteps(runs []*Run) (map[string]MaxStepCell, error) {
	cells := map[string]MaxStepCell{}
	if len(runs) == 0 {
		return cells, nil
	}
	// Agent: 先只解析已经读出的 config，不按 run 再查库。
	axes := make([]runAxis, len(runs))
	plainIDs := make([]string, 0, len(runs))
	axisIDs := make([]string, 0, len(runs))
	skip := map[string]map[string]struct{}{}
	for i, run := range runs {
		custom := axisNames(parseMetricRules(run.Config))
		// Agent: 自定义横轴之外，带上没有被替换的 _step。
		axes[i] = runAxis{id: run.ID, names: withUnreplaced(custom), custom: custom}
		if len(custom) == 0 {
			plainIDs = append(plainIDs, run.ID)
			continue
		}
		axisIDs = append(axisIDs, run.ID)
		set := map[string]struct{}{}
		for _, name := range custom {
			set[name] = struct{}{}
		}
		skip[run.ID] = set
	}
	positions := alignedAxes(axes)
	keySet := map[string]struct{}{}
	for _, item := range axes {
		if len(item.custom) == 0 {
			continue
		}
		// Agent: 多个位置时按整表对齐后的横轴取 value 最大值。定义横轴的表不参加 _step。
		names := item.custom
		if len(item.names) >= 2 {
			names = positions
		}
		for _, name := range names {
			if name == unreplacedAxis {
				continue
			}
			keySet[name] = struct{}{}
		}
	}
	plainSteps, err := db.maxInternalSteps(plainIDs)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	values, err := db.maxAxisValues(axisIDs, keys)
	if err != nil {
		return nil, err
	}
	unreplaced, err := db.maxUnreplacedSteps(axisIDs, skip)
	if err != nil {
		return nil, err
	}
	for _, item := range axes {
		internal := stepMax{value: plainSteps[item.id], ok: true}
		if len(item.custom) > 0 {
			internal = unreplaced[item.id]
		}
		cells[item.id] = maxStepCell(item.names, positions, internal, values[item.id])
	}
	return cells, nil
}

type runAxis struct {
	id     string
	names  []string
	custom []string
}

type stepMax struct {
	value int
	ok    bool
}

// axisNames 收集这个 run 真正用作自定义横轴的指标名，并按名字的小写顺序排列。
// axisNames collects the metrics this run uses as custom x-axes, ordered by lower-case name.
func axisNames(rules metricRules) []string {
	seen := map[string]struct{}{}
	// Agent: 没有 step_metric 的精确名不占一个横轴，避免 train/global_step 把自己算进去。
	add := func(name string, hasStep bool) {
		if !hasStep || name == "" {
			return
		}
		seen[name] = struct{}{}
	}
	for _, def := range rules.exact {
		add(def.stepMetric, def.hasStep)
	}
	for _, glob := range rules.globs {
		add(glob.stepMetric, glob.hasStep)
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		left, right := strings.ToLower(names[i]), strings.ToLower(names[j])
		if left != right {
			return left < right
		}
		return names[i] < names[j]
	})
	return names
}

// withUnreplaced 把没有被替换的 _step 和自定义横轴放在一起，并按名字的小写顺序排列。
// withUnreplaced adds the unreplaced _step beside the custom axes and orders them by lower-case name.
func withUnreplaced(custom []string) []string {
	names := make([]string, 0, len(custom)+1)
	names = append(names, unreplacedAxis)
	for _, name := range custom {
		if name == unreplacedAxis {
			continue
		}
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		left, right := strings.ToLower(names[i]), strings.ToLower(names[j])
		if left != right {
			return left < right
		}
		return names[i] < names[j]
	})
	return names
}

// alignedAxes 只从有两个及以上横轴的 run 收集位置，全表共用这一份顺序。
// alignedAxes collects positions from runs that have two or more axes. The whole table shares that order.
func alignedAxes(axes []runAxis) []string {
	seen := map[string]struct{}{}
	for _, item := range axes {
		if len(item.names) < 2 {
			continue
		}
		for _, name := range item.names {
			seen[name] = struct{}{}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		left, right := strings.ToLower(names[i]), strings.ToLower(names[j])
		if left != right {
			return left < right
		}
		return names[i] < names[j]
	})
	return names
}

// maxStepCell 把一个 run 的横轴最大值收成格子。只有一个数时不对齐，多个位置缺值用 "-"。
// maxStepCell turns one run's axis maxima into a cell. A single number stays unaligned. A missing slot is "-".
func maxStepCell(names, positions []string, internal stepMax, values map[string]float64) MaxStepCell {
	if len(names) == 0 || (len(names) == 1 && names[0] == unreplacedAxis) {
		value := 0
		if internal.ok {
			value = internal.value
		}
		text := formatMaxStep(float64(value))
		return MaxStepCell{Text: text, Sort: text}
	}
	if len(names) == 1 {
		value, ok := values[names[0]]
		if !ok {
			// Agent: 声明了横轴但没有数值时留空，不用内部 step 代替。
			return MaxStepCell{Missing: true}
		}
		text := formatMaxStep(value)
		return MaxStepCell{Text: text, Sort: text}
	}
	own := map[string]struct{}{}
	for _, name := range names {
		own[name] = struct{}{}
	}
	parts := make([]string, len(positions))
	anyValue := false
	firstMissing := true
	var first float64
	for i, name := range positions {
		var value float64
		var ok bool
		// Agent: 没有被替换的横坐标用其他指标的内部 step。定义横轴的表已经排除。
		if name == unreplacedAxis {
			if internal.ok {
				value = float64(internal.value)
				ok = true
			}
		} else {
			value, ok = values[name]
		}
		_, mine := own[name]
		if !mine || !ok {
			parts[i] = "-"
			continue
		}
		anyValue = true
		parts[i] = formatMaxStep(value)
		// Agent: 排序只用第一个位置。这个位置是 "-" 时，后面的数不参与排序。
		if i == 0 {
			firstMissing = false
			first = value
		}
	}
	cell := MaxStepCell{Title: strings.Join(positions, " / ")}
	if !anyValue {
		// Agent: 每个位置都没有值时整格留空，悬停仍列出全部横轴名字。
		cell.Missing = true
		return cell
	}
	cell.Text = strings.Join(parts, " / ")
	if firstMissing {
		cell.Missing = true
		return cell
	}
	cell.Sort = formatMaxStep(first)
	return cell
}

// formatMaxStep 按存储的数值显示，整数不带小数点。
// formatMaxStep prints the stored number, without a decimal point when it is a whole number.
func formatMaxStep(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

// maxInternalSteps 一次取出这些 run 的内部 step 最大值。没有行的 run 不在结果里，调用方按 0 显示。
// maxInternalSteps loads the maximum internal step for these runs in one query. A missing run is shown as 0.
func (db *DB) maxInternalSteps(ids []string) (map[string]int, error) {
	out := map[string]int{}
	if len(ids) == 0 {
		return out, nil
	}
	query := sqlIn(db.SQL(SQLMaxStepsByRuns), "{in}", len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var step int
		if err := rows.Scan(&id, &step); err != nil {
			return nil, err
		}
		out[id] = step
	}
	return out, rows.Err()
}

// maxUnreplacedSteps 取这些 run 里没有被替换的横坐标最大值，并排除定义横轴的指标表。
// maxUnreplacedSteps loads the unreplaced x-axis maximum, excluding metrics that define a custom x-axis.
func (db *DB) maxUnreplacedSteps(ids []string, skip map[string]map[string]struct{}) (map[string]stepMax, error) {
	out := map[string]stepMax{}
	if len(ids) == 0 {
		return out, nil
	}
	for _, id := range []SQLID{SQLMaxScalarStepByRunKey, SQLMaxHistStepByRunKey} {
		byRun, err := db.maxStepByRunKey(ids, id)
		if err != nil {
			return nil, err
		}
		for runID, byKey := range byRun {
			current := out[runID]
			for key, step := range byKey {
				// Agent: train/global_step 这类定义横轴的表不参与这一格的 _step。
				if _, excluded := skip[runID][key]; excluded {
					continue
				}
				if !current.ok || step > current.value {
					current = stepMax{value: step, ok: true}
				}
			}
			out[runID] = current
		}
	}
	return out, nil
}

// maxStepByRunKey 按 run 和指标取出内部 step 的最大值。
// maxStepByRunKey loads the maximum internal step for each run and metric.
func (db *DB) maxStepByRunKey(ids []string, id SQLID) (map[string]map[string]int, error) {
	out := map[string]map[string]int{}
	query := sqlIn(db.SQL(id), "{in}", len(ids))
	args := make([]any, len(ids))
	for i, runID := range ids {
		args[i] = runID
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var runID, key string
		var step int
		if err := rows.Scan(&runID, &key, &step); err != nil {
			return nil, err
		}
		if out[runID] == nil {
			out[runID] = map[string]int{}
		}
		out[runID][key] = step
	}
	return out, rows.Err()
}

// maxAxisValues 一次取出这些 run、这些横轴指标的 value 最大值。
// maxAxisValues loads the maximum value of these axis metrics for these runs in one query.
func (db *DB) maxAxisValues(ids, keys []string) (map[string]map[string]float64, error) {
	out := map[string]map[string]float64{}
	if len(ids) == 0 || len(keys) == 0 {
		return out, nil
	}
	query := sqlIn(db.SQL(SQLMaxValuesByRunKey), "{runs}", len(ids))
	query = sqlIn(query, "{keys}", len(keys))
	args := make([]any, 0, len(ids)+len(keys))
	for _, id := range ids {
		args = append(args, id)
	}
	for _, key := range keys {
		args = append(args, key)
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, key string
		var value float64
		if err := rows.Scan(&id, &key, &value); err != nil {
			return nil, err
		}
		if out[id] == nil {
			out[id] = map[string]float64{}
		}
		out[id][key] = value
	}
	return out, rows.Err()
}

// sqlIn 把模板里的一个占位符换成同样数量的问号。
// sqlIn replaces one template token with the same number of placeholders.
func sqlIn(query, token string, n int) string {
	list := strings.Repeat("?,", n-1) + "?"
	return strings.Replace(query, token, list, 1)
}
