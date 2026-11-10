package tasks

import (
	"encoding/json"
	"math"
	"sort"
	"time"

	"github.com/komari-monitor/komari/database/models"
	"gorm.io/gorm"
)

func savePingIntervalHistory(tx *gorm.DB, taskID uint, history []models.PingIntervalChange) error {
	if history == nil {
		return nil
	}
	raw, err := json.Marshal(history)
	if err != nil {
		return err
	}
	return tx.Model(&models.PingTask{}).Where("id = ?", taskID).Update("interval_history", string(raw)).Error
}

// Keep the predecessor of the retention boundary so a window never loses the
// cadence active when it began. This is configuration history, not a probe.
func updatedPingIntervalHistory(task models.PingTask, interval int, now time.Time) []models.PingIntervalChange {
	history := append([]models.PingIntervalChange(nil), task.IntervalHistory...)
	if interval <= 0 || interval == task.Interval {
		return history
	}
	if len(history) == 0 && task.Interval > 0 {
		history = append(history, models.PingIntervalChange{Interval: task.Interval})
	}
	if len(history) > 0 && !now.After(history[len(history)-1].At) {
		now = history[len(history)-1].At.Add(time.Nanosecond)
	}
	history = append(history, models.PingIntervalChange{At: now.UTC(), Interval: interval})
	first := 0
	for first+1 < len(history) && history[first+1].At.Before(now.Add(-90*24*time.Hour)) {
		first++
	}
	return history[first:]
}

func expectedPingSamples(task models.PingTask, start, end, clientCreatedAt time.Time) int {
	if clientCreatedAt.After(start) {
		start = clientCreatedAt
	}
	if !end.After(start) || task.Interval <= 0 {
		return 0
	}
	history := append([]models.PingIntervalChange(nil), task.IntervalHistory...)
	if len(history) == 0 {
		return int(math.Floor(end.Sub(start).Seconds() / float64(task.Interval)))
	}
	sort.SliceStable(history, func(i, j int) bool { return history[i].At.Before(history[j].At) })
	expected := 0.0
	for index, period := range history {
		if period.Interval <= 0 {
			continue
		}
		from, until := start, end
		if period.At.After(from) {
			from = period.At
		}
		if index+1 < len(history) && history[index+1].At.Before(until) {
			until = history[index+1].At
		}
		if until.After(from) {
			expected += until.Sub(from).Seconds() / float64(period.Interval)
		}
	}
	return int(math.Floor(expected + 1e-9))
}
