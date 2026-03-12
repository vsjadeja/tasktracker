package tasktracker

import (
	"context"
	"database/sql"
	"fmt"
	"io/ioutil"
	"os"
	"testing"

	_ "github.com/mattn/go-sqlite3" // Import go-sqlite3 library
)

func TestNewDbTracker(t *testing.T) {
	ctx := context.TODO()

	dbFile, err := ioutil.TempFile(os.TempDir(), "test-database-*.sqlite")
	if err != nil {
		t.Fatal("failed to create temp file")
	}

	t.Logf("Created database file: %s", dbFile.Name())

	dbFileName := dbFile.Name()
	dbFile.Close()

	db, err := sql.Open("sqlite3", dbFileName) // Open the created SQLite File
	if err != nil {
		t.Fatal(err.Error())
	}
	defer db.Close()
	defer os.Remove(dbFileName)

	_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (
    	id INTEGER PRIMARY KEY,
		userId INTEGER NOT NULL DEFAULT 0,
		topic VARCHAR(50) NOT NULL DEFAULT 'message_processing',
    	code VARCHAR(50) NOT NULL DEFAULT '' UNIQUE,
		processed INTEGER NOT NULL DEFAULT 0,
		total INTEGER NOT NULL DEFAULT 0,
		createdAt DATETIME,
		updatedAt DATETIME,
		stage VARCHAR(70) NOT NULL DEFAULT '',
		stageUpdatedAt UNSIGNED BIGINT NOT NULL DEFAULT 0,
		description VARCHAR(100) NOT NULL DEFAULT '',
		resultUrl VARCHAR(300) NOT NULL DEFAULT '',
		scope CHAR(4) NOT NULL DEFAULT 'BO'
		)`, TableName))

	if err != nil {
		t.Log("Failed to create task_tracker table")
		t.Fatal(err.Error())
	}

	tracker, err := NewDbTracker(db)
	if err != nil {
		t.Fatal(err.Error())
	}

	code := "some-random-key"
	ctx, err = tracker.CreateNewTask(ctx, "message_topic", code, 1, ScopeBO)
	if err != nil {
		t.Fatal(err.Error())
	}
	id := ctx.Value(IdField).(uint64)

	// duplicate key protection
	secondCtx, err := tracker.CreateNewTask(context.Background(), "message_topic", code, 1, ScopeBO)
	if err != nil {
		t.Fatal(err.Error())
	}
	id2 := secondCtx.Value(IdField).(uint64)
	if id != id2 {
		t.Fatal("Incorrect ID between calls")
	}

	t.Logf("Created taskId")

	err = tracker.ReportProcessed(ctx, 1234)
	if err != nil {
		t.Log(err.Error())
		t.Fatal("failed to report progress")
	}

	err = tracker.ReportProcessed(context.TODO(), 999)
	if err == nil {
		t.Fatal("reported progress for invalid taskId")
	}

	err = tracker.ReportStage(ctx, "loading", "Loading information from database")
	if err != nil {
		t.Fatal(err.Error())
	}

	task, err := tracker.GetTaskInfo(ctx, ctx.Value(IdField).(uint64))
	if err != nil {
		t.Log("Failed to load task info")
		t.Fatal(err.Error())
	}

	if task.Id != id {
		t.Fatal("incorrect task Id")
	}

	if task.Code != code {
		t.Fatal("incorrect task code")
	}

	if task.Processed == 0 {
		t.Fatal("incorrect task progress")
	}

	t.Logf("Created: %s, Updated: %s", task.CreatedAt, task.UpdatedAt)

	if task.Stage != "loading" {
		t.Fatal("incorrect stage for task")
	}

	t.Logf("Stage: %s, description: %s", task.Stage, task.Description)

	err = tracker.SetResultUrl(ctx, "https://example.com")
	if err != nil {
		t.Log(err.Error())
		t.Fatal("failed to set result url")
	}
}
