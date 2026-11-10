package tasks

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/komari-monitor/komari/cmd/flags"
	"github.com/komari-monitor/komari/database/dbcore"
	"github.com/komari-monitor/komari/database/models"
	v2 "github.com/komari-monitor/komari/protocol/v2"
)

func TestExpectedPingSamplesUsesEachHistoricalInterval(t *testing.T) {
	end := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	transition := end.Add(-12 * time.Hour)
	task := models.PingTask{Interval: 15, IntervalHistory: []models.PingIntervalChange{
		{Interval: 60}, {At: transition, Interval: 15},
	}}
	for _, test := range []struct {
		name                   string
		start, finish, created time.Time
		want                   int
	}{
		{"one_day_across_change", end.Add(-24 * time.Hour), end, time.Time{}, 3600},
		{"old_interval", end.Add(-24 * time.Hour), transition, time.Time{}, 720},
		{"current_interval", transition, end, time.Time{}, 2880},
		{"new_node", end.Add(-24 * time.Hour), end, end.Add(-time.Hour), 240},
		{"future_node", end.Add(-time.Hour), end, end.Add(time.Hour), 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := expectedPingSamples(task, test.start, test.finish, test.created); got != test.want {
				t.Fatalf("expected samples = %d, want %d", got, test.want)
			}
		})
	}
	// Real missing measurements must still fail the 80% completeness guard.
	if coverage := float64(1800) * 100 / float64(expectedPingSamples(task, end.Add(-24*time.Hour), end, time.Time{})); coverage >= 80 {
		t.Fatalf("a genuine 50%% gap passed completeness: %.1f%%", coverage)
	}
}

func TestPingIntervalHistoryRecordsChangesOnlyAndPreservesPredecessor(t *testing.T) {
	now := time.Now().UTC()
	task := models.PingTask{Interval: 60}
	history := updatedPingIntervalHistory(task, 15, now)
	if len(history) != 2 || history[0].Interval != 60 || !history[0].At.IsZero() || history[1].Interval != 15 {
		t.Fatalf("unexpected initial history: %#v", history)
	}
	task.Interval, task.IntervalHistory = 15, history
	if same := updatedPingIntervalHistory(task, 15, now.Add(time.Minute)); len(same) != 2 {
		t.Fatalf("catalog refresh duplicated interval changes: %#v", same)
	}
	task.IntervalHistory = []models.PingIntervalChange{{Interval: 120}, {At: now.Add(-100 * 24 * time.Hour), Interval: 60}}
	trimmed := updatedPingIntervalHistory(task, 30, now)
	if len(trimmed) != 2 || trimmed[0].Interval != 60 || trimmed[1].Interval != 30 {
		t.Fatalf("boundary predecessor was not retained: %#v", trimmed)
	}
}

func TestTCPQualityToolFailureIsDistinctFromPacketLoss(t *testing.T) {
	if tcpQualityProbeErrorReason("nping_unavailable") == "" {
		t.Fatal("missing tool must have an actionable explanation")
	}
	if tcpQualityProbeErrorReason("no_response") != "" || tcpQualityProbeErrorReason("partial_loss") != "" {
		t.Fatal("genuine network loss must not be classified as a tool failure")
	}
}

func TestManagedTCPQualityIntervalChangesPersistHistoryAndSurviveReload(t *testing.T) {
	flags.DatabaseType = flags.DatabaseTypeSQLite
	flags.DatabaseFile = "file:tcp_mobile_interval_history?mode=memory&cache=shared"
	db := dbcore.GetDBInstance()
	task := models.TCPQualityTask{Name: "cadence-history-test", Enabled: true, ICMPInterval: 60, Interval: 900}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Where("managed_by_tcp_task = ?", task.Id).Delete(&models.PingTask{})
		db.Delete(&task)
	})
	target := v2.TCPQualityTarget{Key: "fj-cm-v4", Address: "192.0.2.1", IPVersion: 4}
	id, err := syncManagedTCPQualityICMPTask(db, &task, target, 0)
	if err != nil {
		t.Fatal(err)
	}
	task.ICMPInterval = 15
	if _, err := syncManagedTCPQualityICMPTask(db, &task, target, id); err != nil {
		t.Fatal(err)
	}
	var stored models.PingTask
	if err := db.First(&stored, id).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Interval != 15 || len(stored.IntervalHistory) != 2 || stored.IntervalHistory[0].Interval != 60 || stored.IntervalHistory[1].Interval != 15 {
		t.Fatalf("history was not serialized correctly: %#v", stored.IntervalHistory)
	}
	before, _ := json.Marshal(stored.IntervalHistory)
	if _, err := syncManagedTCPQualityICMPTask(db, &task, target, id); err != nil {
		t.Fatal(err)
	}
	if err := db.First(&stored, id).Error; err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(stored.IntervalHistory)
	if string(before) != string(after) {
		t.Fatal("catalog refresh rewrote interval history")
	}
}
