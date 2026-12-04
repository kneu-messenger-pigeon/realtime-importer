package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	dekanatEvents "github.com/kneu-messenger-pigeon/dekanat-events"
	"github.com/kneu-messenger-pigeon/events"
	"github.com/kneu-messenger-pigeon/fileStorage"
	"github.com/segmentio/kafka-go"
)

const StorageTimeFormat = time.RFC3339

const UpdateScoreQuery = ScoreSelect + ` WHERE REGDATE > ? AND ID_T_PD_CMS IS NOT NULL ` + ScoreSelectOrderBy

type UpdatedScoresImporterInterface interface {
	Execute(context context.Context)
	AddEvent(event dekanatEvents.ScoreEditEvent)
	GetConfirmed() <-chan dekanatEvents.ScoreEditEvent
}

type UpdatedScoresImporter struct {
	out           io.Writer
	db            *sql.DB
	cache         *timeCache
	writer        events.WriterInterface
	storage       fileStorage.Interface
	currentYear   CurrentYearGetterInterface
	eventQueue    syncQueue[dekanatEvents.ScoreEditEvent]
	confirmed     chan dekanatEvents.ScoreEditEvent
	confirmedOnce sync.Once
	lastRegDate   time.Time
	maxLessonId   MaxLessonIdSetterInterface
}

func (importer *UpdatedScoresImporter) Execute(context context.Context) {
	var err error
	nextTick := time.Tick(defaultPollInterval)
	nextRequiredTick := time.Tick(defaultForcePollInterval)

	requiredPoll := true
	for {
		// one snapshot per poll: events added while it runs stay queued for the next poll
		queue := importer.eventQueue.snapshot()
		if requiredPoll || len(queue) != 0 {
			requiredPoll = false
			err = importer.pullUpdatedScores()
			if err != nil {
				fmt.Fprintf(importer.out, "[%s] Failed to fetch updated scores: %s \n", t(), err)
			}
			importer.determineConfirmedEvents(queue)
		}

		select {
		case <-context.Done():
			return

		case <-nextRequiredTick:
			requiredPoll = true

		case <-nextTick:
		}
	}
}

func (importer *UpdatedScoresImporter) AddEvent(event dekanatEvents.ScoreEditEvent) {
	if !importer.putIntoConfirmedIfSatisfy(&event) {
		importer.eventQueue.add(event)

		if !event.IsCustomGroup() {
			importer.maxLessonId.Set(event.GetLessonId())
		}
	}
}

func (importer *UpdatedScoresImporter) GetConfirmed() <-chan dekanatEvents.ScoreEditEvent {
	return importer.confirmedChan()
}

// confirmedChan returns the channel for confirmed events and creates it on first use.
// Execute runs in its own goroutine, while GetConfirmed and AddEvent are called from other ones,
// so the channel is created exactly once under sync.Once: every caller gets the same, non-nil channel.
func (importer *UpdatedScoresImporter) confirmedChan() chan dekanatEvents.ScoreEditEvent {
	importer.confirmedOnce.Do(func() {
		importer.confirmed = make(chan dekanatEvents.ScoreEditEvent)
	})
	return importer.confirmed
}

// determineConfirmedEvents confirms the satisfied events of the polled snapshot and removes the snapshot
// from the queue. Events added after the snapshot was taken stay queued for the next poll.
func (importer *UpdatedScoresImporter) determineConfirmedEvents(queue []dekanatEvents.ScoreEditEvent) {
	for i := range queue {
		if !importer.putIntoConfirmedIfSatisfy(&queue[i]) {
			importer.putIntoConfirmedIfHasNoChanges(&queue[i])
		}
	}

	importer.eventQueue.removeHead(len(queue))
}

func (importer *UpdatedScoresImporter) putIntoConfirmedIfSatisfy(event *dekanatEvents.ScoreEditEvent) bool {
	if event.Timestamp <= importer.cache.Get(event.GetLessonId(), event.IsCustomGroup()) {
		importer.confirmedChan() <- *event
		return true
	}
	return false
}

func (importer *UpdatedScoresImporter) putIntoConfirmedIfHasNoChanges(event *dekanatEvents.ScoreEditEvent) bool {
	if !event.HasChanges {
		importer.confirmedChan() <- *event
		return true
	}

	return false
}

func (importer *UpdatedScoresImporter) pullUpdatedScores() error {
	fmt.Fprintf(importer.out, "[%s] Check new scores changes after %s \n", t(), importer.getLastRegDate().Format(FirebirdTimeFormat))
	tx, rows, err := queryRowsInTransaction(importer.db, UpdateScoreQuery, importer.getLastRegDate().Format(FirebirdTimeFormat))
	defer closeRowsAndTransaction(rows, tx)
	if err != nil {
		return err
	}
	lessonUpdatedMap := make(map[uint]time.Time)
	customLessonUpdatedMap := make(map[uint]time.Time)

	var messages []kafka.Message
	message := kafka.Message{
		Key: []byte(events.ScoreEventName),
	}
	var event events.ScoreEvent
	event.SyncedAt = time.Now()
	event.ScoreSource = events.Realtime
	nextLastRegDate := importer.getLastRegDate()

	customGroupLessonId := sql.NullInt32{}

	for rows.Next() {
		err = rows.Scan(
			&event.Id, &event.StudentId,
			&event.LessonId, &event.LessonPart,
			&customGroupLessonId,
			&event.DisciplineId, &event.Semester,
			&event.Value, &event.IsAbsent,
			&event.UpdatedAt, &event.IsDeleted,
		)
		if err != nil {
			fmt.Fprintf(importer.out, "[%s] Error with fetching score: %s \n", t(), err)
			continue
		}
		event.Year = importer.currentYear.GetYear()
		if event.UpdatedAt.After(nextLastRegDate) {
			nextLastRegDate = event.UpdatedAt
		}
		message.Value, _ = json.Marshal(event)
		messages = append(messages, message)
		lessonUpdatedMap[event.LessonId] = event.UpdatedAt
		importer.maxLessonId.Set(event.LessonId)

		if customGroupLessonId.Valid {
			customLessonUpdatedMap[uint(customGroupLessonId.Int32)] = event.UpdatedAt
		}
	}
	err = nil
	fmt.Fprintf(
		importer.out, "[%s] Finished importing updated scores since %s to %s - get %d updated records \n", t(),
		importer.getLastRegDate().Format(FirebirdTimeFormat), nextLastRegDate.Format(FirebirdTimeFormat), len(messages),
	)

	if len(messages) != 0 {
		err = importer.setLastRegDate(nextLastRegDate)
		if err == nil {
			err = importer.writer.WriteMessages(context.Background(), messages...)
		}
		if err == nil {
			var lessonId uint
			var updatedAt time.Time
			for lessonId, updatedAt = range lessonUpdatedMap {
				importer.cache.Set(lessonId, false, updatedAt.Unix())
			}

			for lessonId, updatedAt = range customLessonUpdatedMap {
				importer.cache.Set(lessonId, true, updatedAt.Unix())
			}
		}
	}
	return err
}

func (importer *UpdatedScoresImporter) getLastRegDate() time.Time {
	if importer.lastRegDate.IsZero() {
		bytesValue, err := importer.storage.Get()

		if err == nil {
			err = importer.lastRegDate.UnmarshalBinary(bytesValue)
		}

		if err != nil {
			fmt.Fprintf(importer.out, "[%s] Failed to get score Last Rag Date from file %v \n", t(), err)
		}

		if importer.lastRegDate.IsZero() {
			// set non zero for prevent repeat error
			importer.lastRegDate = time.Now().Add(-time.Minute)
		}

		if time.Now().Add(-time.Hour * 6).After(importer.lastRegDate) {
			fmt.Fprintf(importer.out, "[%s] Last Reg Date is too old, set to 6 hours ago \n", t())
			importer.lastRegDate = time.Now().Add(-time.Hour * 6)
		}
	}

	return importer.lastRegDate
}

func (importer *UpdatedScoresImporter) setLastRegDate(newLastRegDate time.Time) (err error) {
	if !importer.lastRegDate.Equal(newLastRegDate) {
		importer.lastRegDate = newLastRegDate.In(time.Local)

		value, _ := importer.lastRegDate.MarshalBinary()
		err = importer.storage.Set(value)

		if err != nil {
			fmt.Fprintf(importer.out, "[%s] Failed to write setLastRegDate %v \n", t(), err)
		}
	}
	return
}
