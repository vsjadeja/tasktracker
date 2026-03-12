package tasktracker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/prometheus/client_golang/prometheus"
	zmmetric "github.com/vsjadeja/metric"
	"go.opentelemetry.io/otel/trace"
)

const TableName = "BackgroundTasks"
const IdField = "taskTrackerId"
const HandlerName = "handlerName"

const DriverMysql = "mysql"
const DriverSqlite = "sqlite"

var (
	_           Tracker = new(DbTracker)
	ErrNoTaskId         = errors.New("no task ID in context")
)

type DbTracker struct {
	db      *sql.DB
	counter *prometheus.CounterVec
	driver  string
}

func NewDbTracker(db *sql.DB) (*DbTracker, error) {
	labels := []string{"handler", "stage"}

	return &DbTracker{
		db:     db,
		driver: DriverSqlite,
		counter: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: zmmetric.Namespace,
			Subsystem: "tasktracker",
			Name:      "stage_time",
			Help:      "The total number of seconds spent in each stage",
		}, labels),
	}, nil
}

func MigrateDbTracker(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    	id BIGINT PRIMARY KEY AUTO_INCREMENT,
		userId BIGINT NOT NULL DEFAULT 0,
		topic VARCHAR(50) NOT NULL DEFAULT 'message_processing',
    	code VARCHAR(50) NOT NULL DEFAULT '' UNIQUE,
		processed INTEGER NOT NULL DEFAULT 0,
		total INTEGER NOT NULL DEFAULT 0,
		createdAt DATETIME,
		updatedAt DATETIME,
		stage VARCHAR(70) NOT NULL DEFAULT '',
		description VARCHAR(100) NOT NULL DEFAULT '',
		resultUrl VARCHAR(300) NOT NULL DEFAULT ''
		) ENGINE=INNODB`, TableName))

	if err != nil {
		return err
	}

	fieldExists, err := ColumnExists(ctx, db, "scope")
	if err != nil {
		return err
	}

	if !fieldExists {
		_, err = db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN scope CHAR(4) NOT NULL DEFAULT 'BO'`, TableName))
		if err != nil {
			return err
		}
	}

	stageUpdatedExists, err := ColumnExists(ctx, db, "stageUpdatedAt")
	if !stageUpdatedExists {
		_, err := db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN stageUpdatedAt BIGINT UNSIGNED NOT NULL DEFAULT 0`, TableName))
		if err != nil {
			return err
		}
	}

	deletedExists, err := ColumnExists(ctx, db, "deletedAt")
	if !deletedExists {
		_, err := db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN deletedAt TIMESTAMP DEFAULT NULL`, TableName))
		return err
	}

	return err
}

func ColumnExists(ctx context.Context, db *sql.DB, column string) (exists bool, err error) {
	total := 0

	err = squirrel.Select("COUNT(1)").
		From("information_schema.COLUMNS").
		Where(squirrel.Eq{"TABLE_NAME": TableName}).
		Where(squirrel.Expr("TABLE_SCHEMA = DATABASE()")).
		Where(squirrel.Eq{"COLUMN_NAME": column}).
		RunWith(db).
		Scan(&total)

	if err != nil {
		return false, err
	}

	if total == 0 {
		return false, nil
	} else {
		return true, nil
	}
}

func (t *DbTracker) SetDriver(driver string) *DbTracker {
	t.driver = driver
	return t
}

// CreateNewTask - create new task with unique code and userId used by zoodmall-bk
func (t *DbTracker) CreateNewTask(ctx context.Context, topic string, code string, userId uint64, scope string) (context.Context, error) {
	builder := squirrel.Insert(TableName).Columns("code", "topic", "userId", "createdAt", "updatedAt", "scope", "stage", "stageUpdatedAt")

	if t.driver == DriverMysql {
		builder = builder.
			Values(code, topic, userId, squirrel.Expr("NOW()"), squirrel.Expr("NOW()"), scope, "registered", time.Now().UnixMilli()).
			Suffix(" ON DUPLICATE KEY UPDATE updatedAt = NOW(), stageUpdatedAt = VALUES(stageUpdatedAt)")
	} else {
		builder = builder.Values(code, topic, userId, time.Now().Format("2006-01-02 15:04:05"), time.Now().Format("2006-01-02 15:04:05"), scope, "registered", time.Now().UnixMilli())
	}

	query, args, err := builder.ToSql()

	res, err := t.db.ExecContext(ctx, query, args...)

	if err != nil {
		if strings.Contains(err.Error(), "Error 1062: Duplicate entry") || strings.Contains(err.Error(), "UNIQUE constraint failed") {
			task, err := t.GetTaskByCode(ctx, code)
			if err != nil {
				return ctx, err
			}

			return context.WithValue(context.WithValue(ctx, IdField, task.Id), HandlerName, topic), nil
		} else {
			return ctx, err
		}
	}

	id, err := res.LastInsertId()
	if err != nil {
		return ctx, err
	}

	return context.WithValue(context.WithValue(ctx, HandlerName, topic), IdField, uint64(id)), nil
}

// ReportProcessed - update information about processed elements
func (t *DbTracker) ReportProcessed(ctx context.Context, processed uint64) error {
	if taskId, ok := ctx.Value(IdField).(uint64); ok {
		span := trace.SpanFromContext(ctx)
		span.AddEvent(fmt.Sprintf("Processed total items: %d", processed))

		return t.updateMetric(ctx, taskId, "processed", processed)
	} else {
		return ErrNoTaskId
	}
}

// ReportEstimatedElements - report expected number of elements, for example total rows number
func (t *DbTracker) ReportEstimatedElements(ctx context.Context, total uint64) error {
	if taskId, ok := ctx.Value(IdField).(uint64); ok {
		return t.updateMetric(ctx, taskId, "total", total)
	} else {
		return ErrNoTaskId
	}
}

func (t *DbTracker) updateMetric(ctx context.Context, id uint64, metricName string, value uint64) error {
	query, args, err := squirrel.Update(TableName).
		Set("updatedAt", time.Now().Format("2006-01-02 15:04:05")).
		Set(metricName, value).
		Where(squirrel.Eq{"id": id}).
		ToSql()
	if err != nil {
		return err
	}

	res, err := t.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}

	if affected, _ := res.RowsAffected(); affected == 0 {
		return errors.New(fmt.Sprintf("failed to update task, no such id: %d", id))
	}

	return nil
}

// ReportStage - notify about current processing stage, for example prepare_query, loading_data, converting and so.
// additional comment used to add human-readable information
func (t *DbTracker) ReportStage(ctx context.Context, stage string, description string) error {
	span := trace.SpanFromContext(ctx)
	span.AddEvent(stage + " : " + description)

	if taskId, ok := ctx.Value(IdField).(uint64); ok {
		currentState, err := t.GetTaskInfo(ctx, taskId)
		if err != nil {
			return err
		}

		query, args, err := squirrel.Update(TableName).
			Set("updatedAt", time.Now().Format("2006-01-02 15:04:05")).
			Set("stageUpdatedAt", time.Now().UnixMilli()).
			Set("stage", stage).
			Set("description", description).
			Where(squirrel.Eq{"id": taskId}).
			ToSql()
		if err != nil {
			return err
		}

		res, err := t.db.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}

		if hnd, ok := ctx.Value(HandlerName).(string); ok {
			diff := time.Now().UnixMilli() - int64(currentState.StageUpdatedAt)
			if diff > 0 {
				t.counter.WithLabelValues(hnd, currentState.Stage).Add(float64(diff))
			}
		}

		if affected, _ := res.RowsAffected(); affected == 0 {
			return errors.New(fmt.Sprintf("failed to update stage information, no such Id: %d", taskId))
		}

		return nil
	} else {
		return ErrNoTaskId
	}
}

// ExtractTaskId - get task ID from context
func (t *DbTracker) ExtractTaskId(ctx context.Context) uint64 {
	if taskId, ok := ctx.Value(IdField).(uint64); ok {
		return taskId
	} else {
		return uint64(0)
	}
}

// SetResultUrl - update result URL
func (t *DbTracker) SetResultUrl(ctx context.Context, url string) error {
	if taskId, ok := ctx.Value(IdField).(uint64); ok {

		query, args, err := squirrel.Update(TableName).
			Set("updatedAt", time.Now().Format("2006-01-02 15:04:05")).
			Set("resultUrl", url).
			Where(squirrel.Eq{"id": taskId}).
			ToSql()
		if err != nil {
			return err
		}

		res, err := t.db.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}

		if affected, _ := res.RowsAffected(); affected == 0 {
			return errors.New(fmt.Sprintf("failed to update result information, no such Id: %d", taskId))
		}

		return nil
	} else {
		return ErrNoTaskId
	}
}

func (t *DbTracker) GetTaskByCode(ctx context.Context, code string) (task TaskInfo, err error) {
	return t.getTaskByQuery(ctx, squirrel.
		Select("id", "code", "userId", "updatedAt", "createdAt", "processed", "stage", "stageUpdatedAt", "description", "resultUrl").
		From(TableName).
		Where(squirrel.Eq{"code": code}))
}

// GetTaskInfo - read task state
func (t *DbTracker) GetTaskInfo(ctx context.Context, taskId uint64) (task TaskInfo, err error) {
	return t.getTaskByQuery(ctx, squirrel.
		Select("id", "code", "userId", "updatedAt", "createdAt", "processed", "stage", "stageUpdatedAt", "description", "resultUrl").
		From(TableName).
		Where(squirrel.Eq{"id": taskId}))
}

func (t *DbTracker) GetIdsByCriteria(ctx context.Context, criteria map[string]interface{}) (ids []uint64, err error) {
	builder := squirrel.Select("id").From(TableName)

	if secondsAgo, ok := criteria[UpdatedBefore]; ok {
		switch secondsAgo.(type) {
		case int64, int, uint64:
			builder = builder.Where(squirrel.Expr("UNIX_TIMESTAMP(updatedAt) < UNIX_TIMESTAMP() - ?", secondsAgo))
		default:
			return nil, errors.New("incorrect type for UpdatedBefore value")
		}
	}

	if hasResults, ok := criteria[HasResults]; ok {
		switch hasResults.(type) {
		case bool:
			results := hasResults.(bool)
			if results {
				builder = builder.Where(squirrel.Expr("LENGTH(resultUrl) != 0"))
			} else {
				builder = builder.Where(squirrel.Expr("resultUrl = ''"))
			}
		default:
			return nil, errors.New("incorrect type for HasResults value")
		}
	}

	if isDeleted, ok := criteria[IsDeleted]; ok {
		switch isDeleted.(type) {
		case bool:
			if isDeleted.(bool) {
				builder = builder.Where(squirrel.Expr("deletedAt IS NOT NULL"))
			} else {
				builder = builder.Where(squirrel.Expr("deletedAt IS NULL"))
			}
		default:
			return nil, errors.New("incorrect type for isDeleted field")
		}
	}

	query, args, err := builder.ToSql()
	rows, err := t.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var id uint64
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}

		ids = append(ids, id)
	}

	return ids, nil
}

// MarkDeleted - mark specific task as deleted
func (t *DbTracker) MarkDeleted(ctx context.Context) error {
	if taskId, ok := ctx.Value(IdField).(uint64); ok {
		_, err := squirrel.Update(TableName).
			Set("deletedAt", squirrel.Expr("NOW()")).
			Set("updatedAt", squirrel.Expr("NOW()")).
			Set("resultUrl", "").
			Set("stage", "deleted").
			Where(squirrel.Eq{"id": taskId}).
			RunWith(t.db).
			ExecContext(ctx)
		if err != nil {
			return err
		}
		return nil
	} else {
		return errors.New("no taskId available in context")
	}
}

func (t *DbTracker) getTaskByQuery(ctx context.Context, builder squirrel.SelectBuilder) (task TaskInfo, err error) {
	query, args, err := builder.ToSql()
	if err != nil {
		return task, err
	}

	rows, err := t.db.QueryContext(ctx, query, args...)
	if err != nil {
		return task, err
	}
	defer rows.Close()

	if !rows.Next() {
		return task, errors.New(fmt.Sprintf("no task found by this query"))
	}

	var taskStage sql.NullString
	var taskDescription sql.NullString

	if err := rows.Scan(&task.Id, &task.Code, &task.UserId, &task.UpdatedAt, &task.CreatedAt, &task.Processed, &taskStage, &task.StageUpdatedAt, &taskDescription, &task.ResultUrl); err != nil {
		return task, err
	}

	if taskStage.Valid {
		task.Stage = taskStage.String
	} else {
		task.Stage = ""
	}

	if taskDescription.Valid {
		task.Description = taskDescription.String
	} else {
		task.Description = ""
	}

	return task, nil
}

func (t *DbTracker) Describe(ch chan<- *prometheus.Desc) {
	t.counter.Describe(ch)
}

func (t *DbTracker) Collect(ch chan<- prometheus.Metric) {
	t.counter.Collect(ch)
}
