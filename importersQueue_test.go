package main

import (
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/VictoriaMetrics/fastcache"
	dekanatEvents "github.com/kneu-messenger-pigeon/dekanat-events"
	"github.com/stretchr/testify/assert"
)

// An event added while Execute is running (as the dispatcher does in production) is not part of the current
// poll's snapshot: it must stay queued and be polled on the next tick instead of being dropped unpolled.
// The database refuses every query, so no event is ever confirmed and each poll writes the fetch error once.
// Run with -race, this also checks AddEvent against Execute for data races.
func TestImportersPollEventAddedWhileRunning(t *testing.T) {
	newFailingDb := func(t *testing.T) *sql.DB {
		db, _, err := sqlmock.New() // no expectations: every transaction fails to begin
		assert.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}

	commonEventData := func(lessonId string) dekanatEvents.CommonEventData {
		return dekanatEvents.CommonEventData{LessonId: lessonId, DisciplineId: "110", Semester: "1"}
	}

	t.Run("DeletedScoresImporter", func(t *testing.T) {
		out := &syncBuffer{}
		importer := &DeletedScoresImporter{out: out, db: newFailingDb(t), cache: fastcache.New(1)}
		importer.AddEvent(dekanatEvents.LessonDeletedEvent{CommonEventData: commonEventData("101")})

		confirmed := runExecute(importer.Execute, importer.GetConfirmed(), func() {
			assert.True(t, out.waitFor("Failed to fetch deleted scores", 1, nil), out.String())
			importer.AddEvent(dekanatEvents.LessonDeletedEvent{CommonEventData: commonEventData("102")})
			assert.True(t, out.waitFor("Failed to fetch deleted scores", 2, nil), out.String())
		})

		assert.Empty(t, confirmed)
		assert.Contains(t, out.String(), "Check deleted scores in regular group [101]")
		assert.Contains(t, out.String(), "Check deleted scores in regular group [102]")
	})

	t.Run("EditedLessonsImporter", func(t *testing.T) {
		out := &syncBuffer{}
		importer := &EditedLessonsImporter{out: out, db: newFailingDb(t), cache: fastcache.New(1)}
		importer.AddEvent(dekanatEvents.LessonEditEvent{CommonEventData: commonEventData("101")})

		confirmed := runExecute(importer.Execute, importer.GetConfirmed(), func() {
			assert.True(t, out.waitFor("Failed to fetch edited lessons", 1, nil), out.String())
			importer.AddEvent(dekanatEvents.LessonEditEvent{CommonEventData: commonEventData("102")})
			assert.True(t, out.waitFor("Failed to fetch edited lessons", 2, nil), out.String())
		})

		assert.Empty(t, confirmed)
		assert.Contains(t, out.String(), "Check edited lessons ids in regular groups: [101]")
		assert.Contains(t, out.String(), "Check edited lessons ids in regular groups: [102]")
	})
}
